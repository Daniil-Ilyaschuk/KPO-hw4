from __future__ import annotations

import json
import random
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, Dict, Optional

from app.db import get_connection

MAX_CAS_RETRIES = 25
PAYMENT_RESULTS_QUEUE = "payment_results"


class AccountAlreadyExistsError(Exception):
    """У пользователя уже открыт счёт."""


class AccountNotFoundError(Exception):
    """Счёт пользователя не найден."""


class CASConflictError(Exception):
    """Исчерпаны попытки оптимистичного обновления баланса (CAS)."""


@dataclass(frozen=True)
class AccountRecord:
    user_id: str
    balance: Decimal
    version: int
    created_at: str
    updated_at: str


def _row_to_account(row: Dict[str, Any]) -> AccountRecord:
    return AccountRecord(
        user_id=row["user_id"],
        balance=Decimal(row["balance"]),
        version=int(row["version"]),
        created_at=row["created_at"].isoformat(),
        updated_at=row["updated_at"].isoformat(),
    )


class PaymentsRepository:
    """Репозиторий счетов, CAS-операций, Transactional Inbox и Transactional Outbox."""

    def create_account(self, user_id: str) -> AccountRecord:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO accounts (user_id, balance, version)
                    VALUES (%s, 0.00, 0)
                    ON CONFLICT (user_id) DO NOTHING
                    RETURNING user_id, balance, version, created_at, updated_at
                    """,
                    (user_id,),
                )
                row = cur.fetchone()
            conn.commit()

        if row is None:
            raise AccountAlreadyExistsError(
                f"Счёт для пользователя '{user_id}' уже существует."
            )
        return _row_to_account(row)

    def get_account(self, user_id: str) -> AccountRecord:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT user_id, balance, version, created_at, updated_at
                    FROM accounts
                    WHERE user_id = %s
                    """,
                    (user_id,),
                )
                row = cur.fetchone()

        if row is None:
            raise AccountNotFoundError(f"Счёт для пользователя '{user_id}' не найден.")
        return _row_to_account(row)

    def topup_account(self, user_id: str, amount: Decimal) -> AccountRecord:
        """
        Пополняет счёт с защитой от параллельных коллизий через Compare-and-Swap (CAS):
        обновление срабатывает только если version совпадает с прочитанной.
        """
        clean_amount = amount.quantize(Decimal("0.01"))

        for _ in range(MAX_CAS_RETRIES):
            with get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT balance, version FROM accounts WHERE user_id = %s",
                        (user_id,),
                    )
                    current = cur.fetchone()
                    if current is None:
                        raise AccountNotFoundError(
                            f"Счёт для пользователя '{user_id}' не найден."
                        )

                    new_balance = (Decimal(current["balance"]) + clean_amount).quantize(
                        Decimal("0.01")
                    )
                    expected_version = int(current["version"])

                    cur.execute(
                        """
                        UPDATE accounts
                        SET balance = %s,
                            version = version + 1,
                            updated_at = NOW()
                        WHERE user_id = %s AND version = %s
                        RETURNING user_id, balance, version, created_at, updated_at
                        """,
                        (new_balance, user_id, expected_version),
                    )
                    updated = cur.fetchone()
                conn.commit()

            if updated is not None:
                return _row_to_account(updated)

            time.sleep(random.uniform(0.005, 0.02))

        raise CASConflictError(
            "Не удалось выполнить пополнение из-за высокой конкуренции обновлений. Повторите запрос."
        )

    def save_inbox_message(
        self,
        message_id: str,
        event_type: str,
        payload: Dict[str, Any],
    ) -> bool:
        """
        Transactional Inbox (часть 1):
        сохраняет входящее событие с дедупликацией по message_id.
        Возвращает True, если сообщение новое, и False, если это дубликат.
        """
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO inbox_messages (message_id, event_type, payload)
                    VALUES (%s, %s, %s::jsonb)
                    ON CONFLICT (message_id) DO NOTHING
                    RETURNING message_id
                    """,
                    (message_id, event_type, json.dumps(payload, ensure_ascii=False)),
                )
                inserted = cur.fetchone()
            conn.commit()
        return inserted is not None

    def process_next_inbox_message(self) -> bool:
        """
        Transactional Inbox (часть 2) + Transactional Outbox (часть 1):
        в рамках одной транзакции:
          1) берёт необработанную задачу оплаты (FOR UPDATE SKIP LOCKED);
          2) проверяет идемпотентность по order_id (processed_payments);
          3) списывает деньги через Compare-and-Swap (version) при наличии счёта и средств;
          4) записывает результат оплаты в outbox_messages;
          5) помечает задачу inbox обработанной.
        """
        with get_connection() as conn:
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT message_id, event_type, payload
                        FROM inbox_messages
                        WHERE processed_at IS NULL
                        ORDER BY received_at ASC
                        FOR UPDATE SKIP LOCKED
                        LIMIT 1
                        """
                    )
                    inbox_row = cur.fetchone()
                    if inbox_row is None:
                        conn.rollback()
                        return False

                    message_id: str = inbox_row["message_id"]
                    payload: Dict[str, Any] = inbox_row["payload"]
                    order_id = str(payload["order_id"])
                    user_id = str(payload["user_id"])
                    amount = Decimal(str(payload["amount"])).quantize(Decimal("0.01"))

                    # Проверка бизнес-идемпотентности по order_id (effectively exactly-once)
                    cur.execute(
                        "SELECT status, reason FROM processed_payments WHERE order_id = %s",
                        (order_id,),
                    )
                    existing_payment = cur.fetchone()

                    payment_status: str
                    reason: Optional[str]

                    if existing_payment is not None:
                        payment_status = str(existing_payment["status"])
                        reason = existing_payment["reason"]
                    else:
                        payment_status, reason = self._debit_with_cas(cur, user_id, amount)
                        cur.execute(
                            """
                            INSERT INTO processed_payments (order_id, user_id, amount, status, reason)
                            VALUES (%s, %s, %s, %s, %s)
                            """,
                            (order_id, user_id, amount, payment_status, reason),
                        )

                    # Transactional Outbox (часть 1) - в той же транзакции
                    outbox_id = str(uuid.uuid4())
                    outbox_payload = {
                        "message_id": outbox_id,
                        "order_id": order_id,
                        "user_id": user_id,
                        "amount": str(amount),
                        "status": payment_status,
                        "reason": reason,
                    }
                    cur.execute(
                        """
                        INSERT INTO outbox_messages (id, event_type, routing_key, payload)
                        VALUES (%s, %s, %s, %s::jsonb)
                        """,
                        (
                            outbox_id,
                            "payment_result",
                            PAYMENT_RESULTS_QUEUE,
                            json.dumps(outbox_payload, ensure_ascii=False),
                        ),
                    )

                    cur.execute(
                        "UPDATE inbox_messages SET processed_at = NOW() WHERE message_id = %s",
                        (message_id,),
                    )

                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise

    @staticmethod
    def _debit_with_cas(
        cur: Any,
        user_id: str,
        amount: Decimal,
    ) -> tuple[str, Optional[str]]:
        """
        Списывает средства через Compare-and-Swap (version) в уровне READ COMMITTED:
        при параллельном изменении счёта другим запросом перечитывает свежую версию.
        """
        for _ in range(MAX_CAS_RETRIES):
            cur.execute(
                "SELECT balance, version FROM accounts WHERE user_id = %s",
                (user_id,),
            )
            account = cur.fetchone()
            if account is None:
                return "FAILED", "Счёт пользователя не найден."

            current_balance = Decimal(account["balance"])
            expected_version = int(account["version"])

            if current_balance < amount:
                return (
                    "FAILED",
                    f"Недостаточно средств на счёте (доступно {current_balance}, требуется {amount}).",
                )

            new_balance = (current_balance - amount).quantize(Decimal("0.01"))
            cur.execute(
                """
                UPDATE accounts
                SET balance = %s,
                    version = version + 1,
                    updated_at = NOW()
                WHERE user_id = %s AND version = %s AND balance >= %s
                RETURNING balance
                """,
                (new_balance, user_id, expected_version, amount),
            )
            if cur.fetchone() is not None:
                return "SUCCEEDED", None

            time.sleep(random.uniform(0.005, 0.02))

        raise CASConflictError(
            f"Конфликт CAS при списании для пользователя '{user_id}'."
        )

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