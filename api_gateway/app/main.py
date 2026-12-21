from __future__ import annotations

import os
from decimal import Decimal
from typing import Annotated, Dict, List, Literal, Optional

from fastapi import FastAPI, Header, HTTPException, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.clients import OrdersClient, PaymentsClient, UpstreamServiceError

ORDERS_SERVICE_URL = os.getenv("ORDERS_SERVICE_URL", "http://orders_service:8001")
PAYMENTS_SERVICE_URL = os.getenv("PAYMENTS_SERVICE_URL", "http://payments_service:8002")
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "10.0"))

orders_client = OrdersClient(
    base_url=ORDERS_SERVICE_URL,
    timeout_seconds=HTTP_TIMEOUT_SECONDS,
)
payments_client = PaymentsClient(
    base_url=PAYMENTS_SERVICE_URL,
    timeout_seconds=HTTP_TIMEOUT_SECONDS,
)


class UTF8JSONResponse(JSONResponse):
    media_type = "application/json; charset=utf-8"


MoneyInput = Annotated[
    Decimal,
    Field(gt=Decimal("0"), max_digits=18, decimal_places=2),
]


class ServiceHealthItem(BaseModel):
    status: Literal["ok", "unavailable"]
    detail: Optional[str] = None


class GatewayHealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    service: str = Field(default="api_gateway")
    dependencies: Dict[str, ServiceHealthItem]


class TopUpRequest(BaseModel):
    amount: MoneyInput = Field(..., examples=[500.0], description="Сумма пополнения (> 0)")


class AccountResponse(BaseModel):
    user_id: str
    balance: float
    version: int
    created_at: str
    updated_at: str


class CreateOrderRequest(BaseModel):
    amount: MoneyInput = Field(..., examples=[120.0], description="Сумма заказа (> 0)")
    description: str = Field(
        ...,
        min_length=1,
        max_length=500,
        examples=["Кружка «Я сдал КПО»"],
        description="Описание заказа",
    )


class OrderResponse(BaseModel):
    id: str
    user_id: str
    amount: float
    description: str
    status: Literal["NEW", "FINISHED", "CANCELLED"]
    failure_reason: Optional[str] = None
    created_at: str
    updated_at: str


app = FastAPI(
    title="ВышМаркет — API Gateway",
    description=(
        "Единая точка входа интернет-магазина «ВышМаркет». "
        "Маршрутизирует запросы в Payments Service и Orders Service."
    ),
    version="1.0.0",
    default_response_class=UTF8JSONResponse,
)


def _require_user_id(x_user_id: str) -> str:
    clean = x_user_id.strip()
    if not clean:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Заголовок X-User-Id не может быть пустым.",
        )
    return clean


@app.exception_handler(UpstreamServiceError)
def upstream_error_handler(_: Request, exc: UpstreamServiceError) -> UTF8JSONResponse:
    if exc.status_code >= 500:
        return UTF8JSONResponse(
            status_code=exc.status_code,
            content={
                "detail": {
                    "error": "upstream_service_error",
                    "service": exc.service_name,
                    "message": exc.message,
                }
            },
        )
    return UTF8JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.message},
    )


@app.get("/health", response_model=GatewayHealthResponse, tags=["System"])
def health() -> GatewayHealthResponse:
    orders_ok, orders_err = orders_client.check_health()
    payments_ok, payments_err = payments_client.check_health()

    overall = "ok" if (orders_ok and payments_ok) else "degraded"
    return GatewayHealthResponse(
        status=overall,
        dependencies={
            "orders_service": ServiceHealthItem(
                status="ok" if orders_ok else "unavailable",
                detail=orders_err,
            ),
            "payments_service": ServiceHealthItem(
                status="ok" if payments_ok else "unavailable",
                detail=payments_err,
            ),
        },
    )


# --- Payments Service routes ---

@app.post(
    "/accounts",
    response_model=AccountResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Payments"],
    summary="Создать счёт пользователя (не более одного счёта на user_id)",
)
def create_account(
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> AccountResponse:
    user_id = _require_user_id(x_user_id)
    return AccountResponse(**payments_client.create_account(user_id))


@app.post(
    "/accounts/topup",
    response_model=AccountResponse,
    tags=["Payments"],
    summary="Пополнить счёт пользователя",
)
def topup_account(
    payload: TopUpRequest,
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> AccountResponse:
    user_id = _require_user_id(x_user_id)
    return AccountResponse(
        **payments_client.topup_account(user_id=user_id, amount=str(payload.amount))
    )


@app.get(
    "/accounts/balance",
    response_model=AccountResponse,
    tags=["Payments"],
    summary="Посмотреть текущий баланс счёта",
)
def get_balance(
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> AccountResponse:
    user_id = _require_user_id(x_user_id)
    return AccountResponse(**payments_client.get_balance(user_id))


# --- Orders Service routes ---

@app.post(
    "/orders",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Orders"],
    summary="Создать заказ (асинхронно запускает оплату через брокер сообщений)",
)
def create_order(
    payload: CreateOrderRequest,
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> OrderResponse:
    user_id = _require_user_id(x_user_id)
    return OrderResponse(
        **orders_client.create_order(
            user_id=user_id,
            amount=str(payload.amount),
            description=payload.description,
        )
    )


@app.get(
    "/orders",
    response_model=List[OrderResponse],
    tags=["Orders"],
    summary="Получить список заказов пользователя",
)
def list_orders(
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> List[OrderResponse]:
    user_id = _require_user_id(x_user_id)
    return [OrderResponse(**item) for item in orders_client.list_orders(user_id)]


@app.get(
    "/orders/{order_id}",
    response_model=OrderResponse,
    tags=["Orders"],
    summary="Посмотреть статус отдельного заказа",
)
def get_order(
    order_id: str,
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> OrderResponse:
    user_id = _require_user_id(x_user_id)
    return OrderResponse(**orders_client.get_order(user_id=user_id, order_id=order_id))