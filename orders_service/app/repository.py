from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, Dict, List, Optional

from app.db import get_connection

PAYMENT_REQUESTS_QUEUE = "payment_requests"


class OrderNotFoundError(Exception):
    """Заказ не найден."""


@dataclass(frozen=True)
class OrderRecord:
    id: str
    user_id: str
    amount: Decimal
    description: str
    status: str
    failure_reason: Optional[str]
    created_at: str
    updated_at: str


def _row_to_order(row: Dict[str, Any]) -> OrderRecord:
    return OrderRecord(
        id=row["id"],
        user_id=row["user_id"],
        amount=Decimal(row["amount"]),
        description=row["description"],
        status=row["status"],
        failure_reason=row["failure_reason"],
        created_at=row["created_at"].isoformat(),
        updated_at=row["updated_at"].isoformat(),
    )


class OrdersRepository:
    """Репозиторий заказов и Transactional Outbox."""

    def create_order_with_outbox(
        self,
        user_id: str,
        amount: Decimal,
        description: str,
    ) -> OrderRecord:
        """
        Transactional Outbox (часть 1):
        атомарно в одной транзакции создаёт заказ со статусом NEW
        и задачу на оплату в таблице outbox_messages.
        """
        order_id = str(uuid.uuid4())
        outbox_id = str(uuid.uuid4())
        clean_amount = amount.quantize(Decimal("0.01"))

        outbox_payload = {
            "message_id": outbox_id,
            "event_type": "payment_requested",
            "order_id": order_id,
            "user_id": user_id,
            "amount": str(clean_amount),
        }

        with get_connection() as conn:
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO orders (id, user_id, amount, description, status)
                        VALUES (%s, %s, %s, %s, 'NEW')
                        RETURNING id, user_id, amount, description, status, failure_reason, created_at, updated_at
                        """,
                        (order_id, user_id, clean_amount, description),
                    )
                    order_row = cur.fetchone()

                    cur.execute(
                        """
                        INSERT INTO outbox_messages (id, event_type, routing_key, payload)
                        VALUES (%s, %s, %s, %s::jsonb)
                        """,
                        (
                            outbox_id,
                            "payment_requested",
                            PAYMENT_REQUESTS_QUEUE,
                            json.dumps(outbox_payload, ensure_ascii=False),
                        ),
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

        return _row_to_order(order_row)

    def list_orders(self, user_id: str) -> List[OrderRecord]:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, user_id, amount, description, status, failure_reason, created_at, updated_at
                    FROM orders
                    WHERE user_id = %s
                    ORDER BY created_at DESC
                    """,
                    (user_id,),
                )
                rows = cur.fetchall()
        return [_row_to_order(row) for row in rows]

    def get_order(self, order_id: str, user_id: str) -> OrderRecord:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, user_id, amount, description, status, failure_reason, created_at, updated_at
                    FROM orders
                    WHERE id = %s AND user_id = %s
                    """,
                    (order_id, user_id),
                )
                row = cur.fetchone()

        if row is None:
            raise OrderNotFoundError(
                f"Заказ '{order_id}' для пользователя '{user_id}' не найден."
            )
        return _row_to_order(row)

    def apply_payment_result(
        self,
        order_id: str,
        payment_status: str,
        reason: Optional[str],
    ) -> bool:
        """
        Идемпотентное обновление статуса заказа по результату оплаты:
        переводит заказ в FINISHED / CANCELLED только из состояния NEW.
        Повторное событие не меняет уже завершённый заказ.
        """
        target_status = "FINISHED" if payment_status == "SUCCEEDED" else "CANCELLED"
        failure_reason = None if target_status == "FINISHED" else reason

        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE orders
                    SET status = %s,
                        failure_reason = %s,
                        updated_at = NOW()
                    WHERE id = %s AND status = 'NEW'
                    RETURNING id
                    """,
                    (target_status, failure_reason, order_id),
                )
                updated = cur.fetchone()
            conn.commit()
        return updated is not None

    def publish_next_outbox_message(
        self,
        publish_fn: Callable[[str, str, Dict[str, Any]], None],
    ) -> bool:
        """
        Transactional Outbox (часть 2):
        берёт одно неотправленное событие, публикует в RabbitMQ с подтверждением брокера
        и фиксирует sent_at.
        """
        with get_connection() as conn:
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT id, routing_key, payload
                        FROM outbox_messages
                        WHERE sent_at IS NULL
                        ORDER BY created_at ASC
                        FOR UPDATE SKIP LOCKED
                        LIMIT 1
                        """
                    )
                    row = cur.fetchone()
                    if row is None:
                        conn.rollback()
                        return False

                    publish_fn(row["routing_key"], row["id"], row["payload"])

                    cur.execute(
                        "UPDATE outbox_messages SET sent_at = NOW() WHERE id = %s",
                        (row["id"],),
                    )
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise