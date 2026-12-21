from __future__ import annotations

import json
import logging
import os
import threading
import uuid
from typing import Any, Dict, List

import pika
from pika.exceptions import AMQPError

from app.repository import PAYMENT_RESULTS_QUEUE, PaymentsRepository

logger = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
PAYMENT_REQUESTS_QUEUE = os.getenv("PAYMENT_REQUESTS_QUEUE", "payment_requests")
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "0.25"))


class PaymentsWorkerManager:
    """
    Управляет тремя фоновыми потоками Payments Service:
      1) Inbox Consumer — читает payment_requests из RabbitMQ и пишет в inbox_messages (ACK после commit).
      2) Inbox Processor — обрабатывает inbox_messages, списывает деньги через CAS и пишет в outbox_messages.
      3) Outbox Publisher — отправляет события из outbox_messages в очередь payment_results.
    """

    def __init__(self, repository: PaymentsRepository) -> None:
        self._repo = repository
        self._stop_event = threading.Event()
        self._threads: List[threading.Thread] = []

    def start(self) -> None:
        self._stop_event.clear()
        self._threads = [
            threading.Thread(
                target=self._run_inbox_consumer,
                name="payments-inbox-consumer",
                daemon=True,
            ),
            threading.Thread(
                target=self._run_inbox_processor,
                name="payments-inbox-processor",
                daemon=True,
            ),
            threading.Thread(
                target=self._run_outbox_publisher,
                name="payments-outbox-publisher",
                daemon=True,
            ),
        ]
        for thread in self._threads:
            thread.start()
        logger.info("Фоновые воркеры Payments Service запущены.")

    def stop(self) -> None:
        self._stop_event.set()
        for thread in self._threads:
            thread.join(timeout=5.0)
        logger.info("Фоновые воркеры Payments Service остановлены.")

    def _connect_rabbitmq(self) -> pika.BlockingConnection:
        params = pika.URLParameters(RABBITMQ_URL)
        params.heartbeat = 60
        params.blocked_connection_timeout = 30
        return pika.BlockingConnection(params)

    def _run_inbox_consumer(self) -> None:
        while not self._stop_event.is_set():
            connection: pika.BlockingConnection | None = None
            try:
                connection = self._connect_rabbitmq()
                channel = connection.channel()
                channel.queue_declare(queue=PAYMENT_REQUESTS_QUEUE, durable=True)
                channel.basic_qos(prefetch_count=10)
                logger.info("Inbox Consumer подключён к очереди '%s'.", PAYMENT_REQUESTS_QUEUE)

                for method, properties, body in channel.consume(
                    queue=PAYMENT_REQUESTS_QUEUE,
                    auto_ack=False,
                    inactivity_timeout=1.0,
                ):
                    if self._stop_event.is_set():
                        break
                    if method is None:
                        continue

                    try:
                        payload = json.loads(body.decode("utf-8"))
                        message_id = str(
                            payload.get("message_id")
                            or getattr(properties, "message_id", None)
                            or uuid.uuid4()
                        )
                        event_type = str(payload.get("event_type", "payment_requested"))
                    except Exception as exc:
                        logger.error("Некорректный JSON в payment_requests: %s", exc)
                        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                        continue

                    try:
                        is_new = self._repo.save_inbox_message(
                            message_id=message_id,
                            event_type=event_type,
                            payload=payload,
                        )
                        # Ручной ACK только после успешной записи в БД (at-least-once)
                        channel.basic_ack(delivery_tag=method.delivery_tag)
                        if not is_new:
                            logger.info(
                                "Дубликат сообщения message_id='%s' проигнорирован (Inbox).",
                                message_id,
                            )
                    except Exception as exc:
                        logger.exception("Ошибка сохранения в Inbox: %s", exc)
                        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                        self._stop_event.wait(1.0)
            except AMQPError as exc:
                logger.warning("Inbox Consumer: потеряно соединение с RabbitMQ (%s). Повтор...", exc)
                self._stop_event.wait(2.0)
            except Exception as exc:
                logger.exception("Неожиданная ошибка Inbox Consumer: %s", exc)
                self._stop_event.wait(2.0)
            finally:
                if connection and connection.is_open:
                    try:
                        connection.close()
                    except Exception:
                        pass

    def _run_inbox_processor(self) -> None:
        while not self._stop_event.is_set():
            try:
                processed = self._repo.process_next_inbox_message()
                if not processed:
                    self._stop_event.wait(POLL_INTERVAL_SECONDS)
            except Exception as exc:
                logger.warning("Ошибка обработки Inbox (будет повтор): %s", exc)
                self._stop_event.wait(0.5)

    def _run_outbox_publisher(self) -> None:
        while not self._stop_event.is_set():
            connection: pika.BlockingConnection | None = None
            try:
                connection = self._connect_rabbitmq()
                channel = connection.channel()
                channel.queue_declare(queue=PAYMENT_RESULTS_QUEUE, durable=True)
                channel.confirm_delivery()
                logger.info("Outbox Publisher подключён к очереди '%s'.", PAYMENT_RESULTS_QUEUE)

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