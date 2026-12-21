from __future__ import annotations

from decimal import Decimal
from typing import Annotated, Literal, Optional

from pydantic import BaseModel, Field, PlainSerializer

MoneyAmount = Annotated[
    Decimal,
    Field(gt=Decimal("0"), max_digits=18, decimal_places=2, examples=[120.0]),
    PlainSerializer(lambda v: float(v), return_type=float),
]

OrderAmount = Annotated[
    Decimal,
    PlainSerializer(lambda v: float(v), return_type=float),
]

OrderStatus = Literal["NEW", "FINISHED", "CANCELLED"]


class HealthResponse(BaseModel):
    status: str = Field(..., examples=["ok"])
    service: str = Field(..., examples=["orders_service"])


class CreateOrderRequest(BaseModel):
    amount: MoneyAmount = Field(..., description="Сумма заказа (строго > 0)")
    description: str = Field(
        ...,
        min_length=1,
        max_length=500,
        description="Описание заказа",
        examples=["Кружка «Я сдал КПО»"],
    )


class OrderResponse(BaseModel):
    id: str = Field(..., description="Уникальный идентификатор заказа")
    user_id: str = Field(..., description="Идентификатор пользователя")
    amount: OrderAmount = Field(..., description="Сумма заказа")
    description: str = Field(..., description="Описание заказа")
    status: OrderStatus = Field(
        ...,
        description="Статус заказа: NEW (ожидает оплаты), FINISHED (оплачен), CANCELLED (оплата не прошла)",
    )
    failure_reason: Optional[str] = Field(
        default=None,
        description="Причина отмены, если оплата не прошла",
    )
    created_at: str = Field(..., description="Дата создания заказа (UTC ISO-8601)")
    updated_at: str = Field(..., description="Дата последнего обновления (UTC ISO-8601)")