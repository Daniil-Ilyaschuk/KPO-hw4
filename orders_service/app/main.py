from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator, List

from fastapi import FastAPI, Header, HTTPException, status
from fastapi.responses import JSONResponse

from app.db import init_db
from app.repository import OrderNotFoundError, OrderRecord, OrdersRepository
from app.schemas import CreateOrderRequest, HealthResponse, OrderResponse
from app.workers import OrdersWorkerManager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


class UTF8JSONResponse(JSONResponse):
    media_type = "application/json; charset=utf-8"


repository = OrdersRepository()
worker_manager = OrdersWorkerManager(repository=repository)


def _require_user_id(x_user_id: str) -> str:
    clean = x_user_id.strip()
    if not clean:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Заголовок X-User-Id не может быть пустым.",
        )
    return clean


def _to_response(record: OrderRecord) -> OrderResponse:
    return OrderResponse(
        id=record.id,
        user_id=record.user_id,
        amount=record.amount,
        description=record.description,
        status=record.status,
        failure_reason=record.failure_reason,
        created_at=record.created_at,
        updated_at=record.updated_at,
    )


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    init_db()
    worker_manager.start()
    try:
        yield
    finally:
        worker_manager.stop()


app = FastAPI(
    title="ВышМаркет — Orders Service",
    description="Микросервис заказов с асинхронным запуском оплаты (Transactional Outbox).",
    version="1.0.0",
    default_response_class=UTF8JSONResponse,
    lifespan=lifespan,
)


@app.get("/health", response_model=HealthResponse, tags=["System"])
def health() -> HealthResponse:
    return HealthResponse(status="ok", service="orders_service")


@app.post(
    "/orders",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Orders"],
    summary="Создать заказ и асинхронно запустить его оплату",
)
def create_order(
    payload: CreateOrderRequest,
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> OrderResponse:
    user_id = _require_user_id(x_user_id)
    description = payload.description.strip()
    if not description:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Поле description не может быть пустым.",
        )

    record = repository.create_order_with_outbox(
        user_id=user_id,
        amount=payload.amount,
        description=description,
    )
    return _to_response(record)


@app.get(
    "/orders",
    response_model=List[OrderResponse],
    tags=["Orders"],
    summary="Получить список всех заказов пользователя",
)
def list_orders(
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> List[OrderResponse]:
    user_id = _require_user_id(x_user_id)
    records = repository.list_orders(user_id)
    return [_to_response(rec) for rec in records]


@app.get(
    "/orders/{order_id}",
    response_model=OrderResponse,
    tags=["Orders"],
    summary="Получить статус конкретного заказа пользователя",
)
def get_order(
    order_id: str,
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> OrderResponse:
    user_id = _require_user_id(x_user_id)
    try:
        record = repository.get_order(order_id=order_id, user_id=user_id)
    except OrderNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    return _to_response(record)