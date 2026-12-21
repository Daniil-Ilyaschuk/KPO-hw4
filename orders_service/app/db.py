from __future__ import annotations

import logging
import os
import time
from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg.rows import dict_row

logger = logging.getLogger(__name__)

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://orders:orders@orders_db:5432/orders",
)


@contextmanager
def get_connection() -> Iterator[psycopg.Connection]:
    conn = psycopg.connect(DATABASE_URL, row_factory=dict_row)
    try:
        yield conn
    finally:
        conn.close()


def init_db(max_retries: int = 30, retry_delay: float = 1.0) -> None:
    """Ожидает готовности PostgreSQL и создаёт таблицы сервиса заказов."""
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            with get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS orders (
                            id TEXT PRIMARY KEY,
                            user_id TEXT NOT NULL,
                            amount NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
                            description TEXT NOT NULL,
                            status TEXT NOT NULL CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED')),
                            failure_reason TEXT NULL,
                            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                        );

                        CREATE INDEX IF NOT EXISTS idx_orders_user_created
                        ON orders (user_id, created_at DESC);

                        CREATE TABLE IF NOT EXISTS outbox_messages (
                            id TEXT PRIMARY KEY,
                            event_type TEXT NOT NULL,
                            routing_key TEXT NOT NULL,
                            payload JSONB NOT NULL,
                            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            sent_at TIMESTAMPTZ NULL
                        );

                        CREATE INDEX IF NOT EXISTS idx_orders_outbox_unsent
                        ON outbox_messages (created_at ASC)
                        WHERE sent_at IS NULL;
                        """
                    )
                conn.commit()
            logger.info("База данных orders_db успешно инициализирована.")
            return
        except Exception as exc:
            last_error = exc
            logger.warning(
                "Ожидание orders_db (попытка %d/%d): %s",
                attempt,
                max_retries,
                exc,
            )
            time.sleep(retry_delay)

    raise RuntimeError(f"Не удалось подключиться к orders_db: {last_error}")