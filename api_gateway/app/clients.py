from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import httpx


@dataclass
class UpstreamServiceError(Exception):
    service_name: str
    status_code: int
    message: str

    def __str__(self) -> str:
        return f"[{self.service_name}] HTTP {self.status_code}: {self.message}"


class BaseServiceClient:
    """Синхронный HTTP-клиент для маршрутизации запросов из API Gateway."""

    def __init__(
        self,
        service_name: str,
        base_url: str,
        timeout_seconds: float = 10.0,
    ) -> None:
        self.service_name = service_name
        self.base_url = base_url.rstrip("/")
        self._timeout = httpx.Timeout(timeout_seconds, connect=3.0)

    @staticmethod
    def _extract_error_detail(response: httpx.Response) -> str:
        try:
            payload = response.json()
            if isinstance(payload, dict) and "detail" in payload:
                return str(payload["detail"])
        except ValueError:
            pass
        text = response.text.strip()
        return text or f"Сервис вернул код {response.status_code}."

    def _request(
        self,
        method: str,
        path: str,
        user_id: Optional[str] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> httpx.Response:
        url = f"{self.base_url}{path}"
        headers: Dict[str, str] = {}
        if user_id is not None:
            headers["X-User-Id"] = user_id

        try:
            with httpx.Client(timeout=self._timeout) as client:
                response = client.request(
                    method,
                    url,
                    headers=headers,
                    json=json_body,
                )
        except httpx.TimeoutException as exc:
            raise UpstreamServiceError(
                service_name=self.service_name,
                status_code=504,
                message=f"Сервис '{self.service_name}' не ответил за отведённое время.",
            ) from exc
        except httpx.RequestError as exc:
            raise UpstreamServiceError(
                service_name=self.service_name,
                status_code=503,
                message=f"Сервис '{self.service_name}' временно недоступен.",
            ) from exc

        if response.status_code >= 500:
            raise UpstreamServiceError(
                service_name=self.service_name,
                status_code=502,
                message=(
                    f"Внутренняя ошибка сервиса '{self.service_name}': "
                    f"{self._extract_error_detail(response)}"
                ),
            )

        if response.status_code >= 400:
            raise UpstreamServiceError(
                service_name=self.service_name,
                status_code=response.status_code,
                message=self._extract_error_detail(response),
            )

        return response

    def check_health(self) -> Tuple[bool, Optional[str]]:
        try:
            with httpx.Client(timeout=httpx.Timeout(2.0, connect=1.5)) as client:
                resp = client.get(f"{self.base_url}/health")
            if resp.status_code == 200:
                return True, None
            return False, f"HTTP {resp.status_code}"
        except httpx.RequestError:
            return False, "нет соединения"


class PaymentsClient(BaseServiceClient):
    def __init__(self, base_url: str, timeout_seconds: float = 10.0) -> None:
        super().__init__("payments_service", base_url, timeout_seconds)

    def create_account(self, user_id: str) -> Dict[str, Any]:
        return self._request("POST", "/accounts", user_id=user_id).json()

    def topup_account(self, user_id: str, amount: str) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/accounts/topup",
            user_id=user_id,
            json_body={"amount": amount},
        ).json()

    def get_balance(self, user_id: str) -> Dict[str, Any]:
        return self._request("GET", "/accounts/balance", user_id=user_id).json()


class OrdersClient(BaseServiceClient):
    def __init__(self, base_url: str, timeout_seconds: float = 10.0) -> None:
        super().__init__("orders_service", base_url, timeout_seconds)

    def create_order(
        self,
        user_id: str,
        amount: str,
        description: str,
    ) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/orders",
            user_id=user_id,
            json_body={"amount": amount, "description": description},
        ).json()

    def list_orders(self, user_id: str) -> List[Dict[str, Any]]:
        return self._request("GET", "/orders", user_id=user_id).json()

    def get_order(self, user_id: str, order_id: str) -> Dict[str, Any]:
        return self._request("GET", f"/orders/{order_id}", user_id=user_id).json()