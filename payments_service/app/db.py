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
    "postgresql://payments:payments@payments_db:5432/payments",
)


@contextmanager
def get_connection() -> Iterator[psycopg.Connection]:
    conn = psycopg.connect(DATABASE_URL, row_factory=dict_row)
    try:
        yield conn
    finally:
        conn.close()


def init_db(max_retries: int = 30, retry_delay: float = 1.0) -> None:
    """Ожидает готовности PostgreSQL и создаёт таблицы сервиса оплат."""
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            with get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS accounts (
                            user_id TEXT PRIMARY KEY,
                            balance NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (balance >= 0),
                            version INTEGER NOT NULL DEFAULT 0,
                            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                        );

                        CREATE TABLE IF NOT EXISTS inbox_messages (
                            message_id TEXT PRIMARY KEY,
                            event_type TEXT NOT NULL,
                            payload JSONB NOT NULL,
                            received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            processed_at TIMESTAMPTZ NULL
                        );

                        CREATE INDEX IF NOT EXISTS idx_payments_inbox_unprocessed
                        ON inbox_messages (received_at ASC)
                        WHERE processed_at IS NULL;

                        CREATE TABLE IF NOT EXISTS processed_payments (
                            order_id TEXT PRIMARY KEY,
                            user_id TEXT NOT NULL,
                            amount NUMERIC(18, 2) NOT NULL,
                            status TEXT NOT NULL,
                            reason TEXT NULL,
                            processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                        );

                        CREATE TABLE IF NOT EXISTS outbox_messages (
                            id TEXT PRIMARY KEY,
                            event_type TEXT NOT NULL,
                            routing_key TEXT NOT NULL,
                            payload JSONB NOT NULL,
                            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            sent_at TIMESTAMPTZ NULL
                        );

                        CREATE INDEX IF NOT EXISTS idx_payments_outbox_unsent
                        ON outbox_messages (created_at ASC)
                        WHERE sent_at IS NULL;
                        """
                    )
                conn.commit()
            logger.info("База данных payments_db успешно инициализирована.")
            return
        except Exception as exc:
            last_error = exc
            logger.warning(
                "Ожидание payments_db (попытка %d/%d): %s",
                attempt,
                max_retries,
                exc,
            )
            time.sleep(retry_delay)

    raise RuntimeError(f"Не удалось подключиться к payments_db: {last_error}")