from __future__ import annotations

from decimal import Decimal
from typing import Annotated

from pydantic import BaseModel, Field, PlainSerializer

MoneyAmount = Annotated[
    Decimal,
    Field(gt=Decimal("0"), max_digits=18, decimal_places=2, examples=[500.0]),
    PlainSerializer(lambda v: float(v), return_type=float),
]

BalanceAmount = Annotated[
    Decimal,
    PlainSerializer(lambda v: float(v), return_type=float),
]


class HealthResponse(BaseModel):
    status: str = Field(..., examples=["ok"])
    service: str = Field(..., examples=["payments_service"])


class TopUpRequest(BaseModel):
    amount: MoneyAmount = Field(..., description="Сумма пополнения (строго > 0)")


class AccountResponse(BaseModel):
    user_id: str = Field(..., description="Идентификатор пользователя")
    balance: BalanceAmount = Field(..., description="Текущий баланс счёта")
    version: int = Field(..., ge=0, description="Версия записи для Compare-and-Swap")
    created_at: str = Field(..., description="Дата создания счёта (UTC ISO-8601)")
    updated_at: str = Field(..., description="Дата последнего обновления (UTC ISO-8601)")