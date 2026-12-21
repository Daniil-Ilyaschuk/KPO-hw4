from __future__ import annotations

import base64
import json
import time
import unittest
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Optional, Tuple

BASE_URL = "http://localhost:8000"
RABBITMQ_PUBLISH_URL = "http://localhost:15672/api/exchanges/%2F/amq.default/publish"
RABBITMQ_AUTH_HEADER = "Basic " + base64.b64encode(b"guest:guest").decode("ascii")


def _api_request(
    method: str,
    path: str,
    user_id: Optional[str] = None,
    body: Optional[Dict[str, Any]] = None,
) -> Tuple[int, Any]:
    headers: Dict[str, str] = {}
    if user_id is not None:
        headers["X-User-Id"] = user_id

    data: Optional[bytes] = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(
        f"{BASE_URL}{path}",
        data=data,
        headers=headers,
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            payload = json.loads(raw)
        except ValueError:
            payload = raw
        return exc.code, payload


def _wait_order_final_status(
    user_id: str,
    order_id: str,
    timeout_seconds: float = 10.0,
) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    last_order: Dict[str, Any] = {}
    while time.monotonic() < deadline:
        code, order = _api_request("GET", f"/orders/{order_id}", user_id=user_id)
        if code == 200 and isinstance(order, dict):
            last_order = order
            if order.get("status") in ("FINISHED", "CANCELLED"):
                return order
        time.sleep(0.2)
    raise AssertionError(
        f"Заказ {order_id} не вышел из статуса NEW за {timeout_seconds}s: {last_order}"
    )


def _publish_to_rabbitmq(
    routing_key: str,
    payload: Dict[str, Any],
    message_id: str,
) -> bool:
    envelope = {
        "properties": {
            "delivery_mode": 2,
            "content_type": "application/json",
            "message_id": message_id,
        },
        "routing_key": routing_key,
        "payload": json.dumps(payload, ensure_ascii=False),
        "payload_encoding": "string",
    }
    req = urllib.request.Request(
        RABBITMQ_PUBLISH_URL,
        data=json.dumps(envelope).encode("utf-8"),
        headers={
            "Authorization": RABBITMQ_AUTH_HEADER,
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        result = json.loads(resp.read().decode("utf-8"))
        return bool(result.get("routed"))


class TestVyshMarketIntegration(unittest.TestCase):
    def _new_user(self, prefix: str) -> str:
        return f"{prefix}-{uuid.uuid4().hex[:8]}"

    def test_01_health_check_ok(self) -> None:
        code, body = _api_request("GET", "/health")
        self.assertEqual(code, 200)
        self.assertEqual(body["status"], "ok")
        self.assertEqual(body["dependencies"]["orders_service"]["status"], "ok")
        self.assertEqual(body["dependencies"]["payments_service"]["status"], "ok")

    def test_02_single_account_per_user(self) -> None:
        user_id = self._new_user("uniq")

        code1, acc = _api_request("POST", "/accounts", user_id=user_id)
        self.assertEqual(code1, 201)
        self.assertEqual(acc["balance"], 0.0)
        self.assertEqual(acc["version"], 0)

        code2, err = _api_request("POST", "/accounts", user_id=user_id)
        self.assertEqual(code2, 409)
        self.assertIn("уже существует", str(err))

    def test_03_successful_order_payment_flow(self) -> None:
        user_id = self._new_user("ok")

        code, _ = _api_request("POST", "/accounts", user_id=user_id)
        self.assertEqual(code, 201)

        code, topped = _api_request("POST", "/accounts/topup", user_id=user_id, body={"amount": 500})
        self.assertEqual(code, 200)
        self.assertEqual(topped["balance"], 500.0)

        code, created = _api_request(
            "POST",
            "/orders",
            user_id=user_id,
            body={"amount": 120, "description": "Кружка Я сдал КПО"},
        )
        self.assertEqual(code, 201)
        self.assertEqual(created["status"], "NEW")

        finished = _wait_order_final_status(user_id, created["id"])
        self.assertEqual(finished["status"], "FINISHED")
        self.assertIsNone(finished["failure_reason"])

        code, balance = _api_request("GET", "/accounts/balance", user_id=user_id)
        self.assertEqual(code, 200)
        self.assertEqual(balance["balance"], 380.0)
        self.assertEqual(balance["version"], 2)

        code, orders = _api_request("GET", "/orders", user_id=user_id)
        self.assertEqual(code, 200)
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders[0]["id"], created["id"])
        self.assertEqual(orders[0]["status"], "FINISHED")

    def test_04_insufficient_funds_cancels_order(self) -> None:
        user_id = self._new_user("poor")

        self.assertEqual(_api_request("POST", "/accounts", user_id=user_id)[0], 201)
        self.assertEqual(
            _api_request("POST", "/accounts/topup", user_id=user_id, body={"amount": 100})[0],
            200,
        )

        code, created = _api_request(
            "POST",
            "/orders",
            user_id=user_id,
            body={"amount": 250, "description": "Термос Горячий фикс"},
        )
        self.assertEqual(code, 201)

        cancelled = _wait_order_final_status(user_id, created["id"])
        self.assertEqual(cancelled["status"], "CANCELLED")
        self.assertIn("Недостаточно средств", cancelled["failure_reason"] or "")

        _, balance = _api_request("GET", "/accounts/balance", user_id=user_id)
        self.assertEqual(balance["balance"], 100.0)

    def test_05_missing_account_cancels_order(self) -> None:
        user_id = self._new_user("noacc")

        code, created = _api_request(
            "POST",
            "/orders",
            user_id=user_id,
            body={"amount": 90, "description": "CAS и другие страшилки"},
        )
        self.assertEqual(code, 201)

        cancelled = _wait_order_final_status(user_id, created["id"])
        self.assertEqual(cancelled["status"], "CANCELLED")
        self.assertIn("не найден", cancelled["failure_reason"] or "")

    def test_06_duplicate_payment_messages_debit_only_once(self) -> None:
        user_id = self._new_user("dedup")

        self.assertEqual(_api_request("POST", "/accounts", user_id=user_id)[0], 201)
        self.assertEqual(
            _api_request("POST", "/accounts/topup", user_id=user_id, body={"amount": 500})[0],
            200,
        )

        code, created = _api_request(
            "POST",
            "/orders",
            user_id=user_id,
            body={"amount": 100, "description": "Inbox для чайников"},
        )
        self.assertEqual(code, 201)

        finished = _wait_order_final_status(user_id, created["id"])
        self.assertEqual(finished["status"], "FINISHED")

        # Вбрасываем дубликаты прямо в очередь payment_requests:
        # 1) с повторяющимся message_id (проверка дедупликации Inbox)
        # 2) с новым message_id для того же order_id (проверка processed_payments)
        dup_msg_id = str(uuid.uuid4())
        payload_same_id = {
            "message_id": dup_msg_id,
            "event_type": "payment_requested",
            "order_id": created["id"],
            "user_id": user_id,
            "amount": "100.00",
        }
        self.assertTrue(_publish_to_rabbitmq("payment_requests", payload_same_id, dup_msg_id))
        self.assertTrue(_publish_to_rabbitmq("payment_requests", payload_same_id, dup_msg_id))

        new_msg_id = str(uuid.uuid4())
        payload_new_id = {
            "message_id": new_msg_id,
            "event_type": "payment_requested",
            "order_id": created["id"],
            "user_id": user_id,
            "amount": "100.00",
        }
        self.assertTrue(_publish_to_rabbitmq("payment_requests", payload_new_id, new_msg_id))

        time.sleep(1.5)

        _, balance = _api_request("GET", "/accounts/balance", user_id=user_id)
        self.assertEqual(balance["balance"], 400.0)

        _, order_after = _api_request("GET", f"/orders/{created['id']}", user_id=user_id)
        self.assertEqual(order_after["status"], "FINISHED")

    def test_07_concurrent_topups_and_orders_cas(self) -> None:
        user_id = self._new_user("cas")
        self.assertEqual(_api_request("POST", "/accounts", user_id=user_id)[0], 201)

        # Фаза 1: 10 параллельных пополнений по 50 => ожидаем ровно 500 (version == 10)
        def do_topup(amount: int) -> int:
            status_code, _ = _api_request(
                "POST",
                "/accounts/topup",
                user_id=user_id,
                body={"amount": amount},
            )
            return status_code

        with ThreadPoolExecutor(max_workers=10) as pool:
            topup_codes = list(pool.map(do_topup, [50] * 10))
        self.assertTrue(all(code == 200 for code in topup_codes), topup_codes)

        _, mid_balance = _api_request("GET", "/accounts/balance", user_id=user_id)
        self.assertEqual(mid_balance["balance"], 500.0)
        self.assertEqual(mid_balance["version"], 10)

        # Фаза 2: одновременно 5 пополнений по +20 (+100) и 5 заказов по -40 (-200)
        # Итоговый баланс обязан быть ровно 500 + 100 - 200 = 400.0 (version == 20)
        def do_order(idx: int) -> Tuple[int, str]:
            status_code, body = _api_request(
                "POST",
                "/orders",
                user_id=user_id,
                body={"amount": 40, "description": f"Параллельный заказ #{idx}"},
            )
            return status_code, body["id"]

        with ThreadPoolExecutor(max_workers=10) as pool:
            topup_futures = [pool.submit(do_topup, 20) for _ in range(5)]
            order_futures = [pool.submit(do_order, i) for i in range(5)]

            mixed_topup_codes = [f.result() for f in topup_futures]
            created_orders = [f.result() for f in order_futures]

        self.assertTrue(all(code == 200 for code in mixed_topup_codes))
        self.assertTrue(all(code == 201 for code, _ in created_orders))

        for _, order_id in created_orders:
            final_order = _wait_order_final_status(user_id, order_id, timeout_seconds=15.0)
            self.assertEqual(final_order["status"], "FINISHED")

        _, final_balance = _api_request("GET", "/accounts/balance", user_id=user_id)
        self.assertEqual(final_balance["balance"], 400.0)
        self.assertEqual(final_balance["version"], 20)


if __name__ == "__main__":
    unittest.main()