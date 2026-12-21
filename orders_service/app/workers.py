from __future__ import annotations

import json
import logging
import os
import threading
from typing import Any, Dict, List

import pika
from pika.exceptions import AMQPError

from app.repository import PAYMENT_REQUESTS_QUEUE, OrdersRepository

logger = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
PAYMENT_RESULTS_QUEUE = os.getenv("PAYMENT_RESULTS_QUEUE", "payment_results")
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "0.25"))


class OrdersWorkerManager:
    """
    Управляет двумя фоновыми потоками Orders Service:
      1) Outbox Publisher — отправляет задачи на оплату из outbox_messages в очередь payment_requests.
      2) Results Consumer — читает результаты оплаты из payment_results и идемпотентно обновляет заказ.
    """

    def __init__(self, repository: OrdersRepository) -> None:
        self._repo = repository
        self._stop_event = threading.Event()
        self._threads: List[threading.Thread] = []

    def start(self) -> None:
        self._stop_event.clear()
        self._threads = [
            threading.Thread(
                target=self._run_outbox_publisher,
                name="orders-outbox-publisher",
                daemon=True,
            ),
            threading.Thread(
                target=self._run_results_consumer,
                name="orders-results-consumer",
                daemon=True,
            ),
        ]
        for thread in self._threads:
            thread.start()
        logger.info("Фоновые воркеры Orders Service запущены.")

    def stop(self) -> None:
        self._stop_event.set()
        for thread in self._threads:
            thread.join(timeout=5.0)
        logger.info("Фоновые воркеры Orders Service остановлены.")

    def _connect_rabbitmq(self) -> pika.BlockingConnection:
        params = pika.URLParameters(RABBITMQ_URL)
        params.heartbeat = 60
        params.blocked_connection_timeout = 30
        return pika.BlockingConnection(params)

    def _run_outbox_publisher(self) -> None:
        while not self._stop_event.is_set():
            connection: pika.BlockingConnection | None = None
            try:
                connection = self._connect_rabbitmq()
                channel = connection.channel()
                channel.queue_declare(queue=PAYMENT_REQUESTS_QUEUE, durable=True)
                channel.confirm_delivery()
                logger.info("Outbox Publisher подключён к очереди '%s'.", PAYMENT_REQUESTS_QUEUE)

                def publish_fn(
                    routing_key: str,
                    message_id: str,
                    payload: Dict[str, Any],
                ) -> None:
                    channel.basic_publish(
                        exchange="",
                        routing_key=routing_key,
                        body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                        properties=pika.BasicProperties(
                            delivery_mode=2,
                            content_type="application/json",
                            message_id=message_id,
                        ),
                        mandatory=False,
                    )

                while not self._stop_event.is_set():
                    connection.process_data_events(time_limit=0)
                    sent = self._repo.publish_next_outbox_message(publish_fn)
                    if not sent:
                        self._stop_event.wait(POLL_INTERVAL_SECONDS)
            except AMQPError as exc:
                logger.warning("Outbox Publisher: потеряно соединение с RabbitMQ (%s). Повтор...", exc)
                self._stop_event.wait(2.0)
            except Exception as exc:
                logger.exception("Ошибка Outbox Publisher: %s", exc)
                self._stop_event.wait(1.0)
            finally:
                if connection and connection.is_open:
                    try:
                        connection.close()
                    except Exception:
                        pass

    def _run_results_consumer(self) -> None:
        while not self._stop_event.is_set():
            connection: pika.BlockingConnection | None = None
            try:
                connection = self._connect_rabbitmq()
                channel = connection.channel()
                channel.queue_declare(queue=PAYMENT_RESULTS_QUEUE, durable=True)
                channel.basic_qos(prefetch_count=10)
                logger.info("Results Consumer подключён к очереди '%s'.", PAYMENT_RESULTS_QUEUE)

                for method, _properties, body in channel.consume(
                    queue=PAYMENT_RESULTS_QUEUE,
                    auto_ack=False,
                    inactivity_timeout=1.0,
                ):
                    if self._stop_event.is_set():
                        break
                    if method is None:
                        continue

                    try:
                        payload = json.loads(body.decode("utf-8"))
                        order_id = str(payload["order_id"])
                        payment_status = str(payload["status"])
                        reason = payload.get("reason")
                    except Exception as exc:
                        logger.error("Некорректный JSON в payment_results: %s", exc)
                        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                        continue

                    try:
                        changed = self._repo.apply_payment_result(
                            order_id=order_id,
                            payment_status=payment_status,
                            reason=str(reason) if reason is not None else None,
                        )
                        # Ручной ACK только после успешного коммита в БД
                        channel.basic_ack(delivery_tag=method.delivery_tag)
                        if changed:
                            logger.info(
                                "Статус заказа '%s' обновлён по результату оплаты '%s'.",
                                order_id,
                                payment_status,
                            )
                        else:
                            logger.info(
                                "Событие оплаты для заказа '%s' проигнорировано (уже обработан или не найден).",
                                order_id,
                            )
                    except Exception as exc:
                        logger.exception("Ошибка обновления статуса заказа '%s': %s", order_id, exc)
                        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                        self._stop_event.wait(1.0)
            except AMQPError as exc:
                logger.warning("Results Consumer: потеряно соединение с RabbitMQ (%s). Повтор...", exc)
                self._stop_event.wait(2.0)
            except Exception as exc:
                logger.exception("Неожиданная ошибка Results Consumer: %s", exc)
                self._stop_event.wait(2.0)
            finally:
                if connection and connection.is_open:
                    try:
                        connection.close()
                    except Exception:
                        pass