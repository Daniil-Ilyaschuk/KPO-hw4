from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, Header, HTTPException, status
from fastapi.responses import JSONResponse

from app.db import init_db
from app.repository import (
    AccountAlreadyExistsError,
    AccountNotFoundError,
    AccountRecord,
    CASConflictError,
    PaymentsRepository,
)
from app.schemas import AccountResponse, HealthResponse, TopUpRequest
from app.workers import PaymentsWorkerManager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


class UTF8JSONResponse(JSONResponse):
    media_type = "application/json; charset=utf-8"


repository = PaymentsRepository()
worker_manager = PaymentsWorkerManager(repository=repository)


def _require_user_id(x_user_id: str) -> str:
    clean = x_user_id.strip()
    if not clean:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Заголовок X-User-Id не может быть пустым.",
        )
    return clean


def _to_response(record: AccountRecord) -> AccountResponse:
    return AccountResponse(
        user_id=record.user_id,
        balance=record.balance,
        version=record.version,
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
    title="ВышМаркет — Payments Service",
    description="Микросервис счетов и асинхронного списания оплат (CAS + Transactional Inbox/Outbox).",
    version="1.0.0",
    default_response_class=UTF8JSONResponse,
    lifespan=lifespan,
)


@app.get("/health", response_model=HealthResponse, tags=["System"])
def health() -> HealthResponse:
    return HealthResponse(status="ok", service="payments_service")


@app.post(
    "/accounts",
    response_model=AccountResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Accounts"],
    summary="Создать счёт пользователя (не более одного счёта на user_id)",
)
def create_account(
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> AccountResponse:
    user_id = _require_user_id(x_user_id)
    try:
        record = repository.create_account(user_id)
    except AccountAlreadyExistsError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    return _to_response(record)


@app.post(
    "/accounts/topup",
    response_model=AccountResponse,
    tags=["Accounts"],
    summary="Пополнить счёт пользователя (потокобезопасно через CAS)",
)
def topup_account(
    payload: TopUpRequest,
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> AccountResponse:
    user_id = _require_user_id(x_user_id)
    try:
        record = repository.topup_account(user_id=user_id, amount=payload.amount)
    except AccountNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except CASConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    return _to_response(record)


@app.get(
    "/accounts/balance",
    response_model=AccountResponse,
    tags=["Accounts"],
    summary="Посмотреть текущий баланс счёта пользователя",
)
def get_balance(
    x_user_id: str = Header(..., alias="X-User-Id", description="Идентификатор пользователя"),
) -> AccountResponse:
    user_id = _require_user_id(x_user_id)
    try:
        record = repository.get_account(user_id)
    except AccountNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    return _to_response(record)