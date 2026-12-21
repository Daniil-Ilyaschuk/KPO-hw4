# ВышМаркет — Асинхронный микросервисный маркетплейс (КПО ДЗ-4)

Серверная часть интернет-магазина **«ВышМаркет»** с асинхронным межсервисным взаимодействием через брокер сообщений **RabbitMQ**, гарантией доставки `at-least-once`, семантикой списания **`effectively exactly-once`**, паттернами **Transactional Outbox / Transactional Inbox** и защитой баланса от параллельных гонок через **Compare-and-Swap (CAS)**.

**Технологический стек:** Python 3.11, FastAPI, Uvicorn, PostgreSQL 16 (две полностью изолированные БД), RabbitMQ 3 (Management UI), `psycopg` v3, `pika`, `httpx`, Docker Compose.

---

## 1. Архитектура и разделение ответственности

Система разворачивается в **6 Docker-контейнерах**: три прикладных сервиса, две изолированные базы данных PostgreSQL и брокер сообщений RabbitMQ. Общей базы данных между сервисами нет.

```text
                                 HTTP (X-User-Id)
   [Клиент / Swagger / Postman] ──────────────────► [ API Gateway :8000 ]
                                                      │               │
                                 POST/GET /orders     │               │ POST/GET /accounts...
                                                      ▼               ▼
                              ┌───────────────────────────┐       ┌────────────────────────────┐
                              │   Orders Service :8001    │       │   Payments Service :8002   │
                              │  - БД: orders_db (PG16)   │       │  - БД: payments_db (PG16)  │
                              │  - Transactional Outbox   │       │  - Transactional Inbox     │
                              │  - Идемпотентный Consumer │       │  - Transactional Outbox    │
                              └─────────────┬─────────────┘       │  - CAS (version) на счетах │
                                            │   ▲                 └──────────────┬─────────────┘
                              payment_      │   │ payment_                       │   ▲
                              requests      │   │ results          payment_      │   │ payment_
                                            ▼   │                  results       ▼   │ requests
                                       ┌────────────────────────────────────────────────┐
                                       │     RabbitMQ :5672 (UI :15672, durable queues) │
                                       └────────────────────────────────────────────────┘
```

### Зоны ответственности компонентов

1. **`api_gateway` (`:8000`)** — отвечает **только за маршрутизацию запросов**:
   * не хранит данные и не содержит бизнес-логики;
   * пробрасывает заголовок `X-User-Id` в целевой микросервис;
   * предоставляет единый Swagger (`/docs`), агрегированный `/health` и структурированную обработку недоступности микросервисов (`503` / `504` / `502` вместо `500`).

2. **`orders_service` (`:8001` + `orders_db`)** — управление заказами:
   * создание заказа (`POST /orders`) со статусом `NEW` и асинхронным запуском оплаты;
   * просмотр списка заказов пользователя (`GET /orders`) и статуса отдельного заказа (`GET /orders/{order_id}`);
   * реализация **Transactional Outbox** для гарантированной отправки задачи оплаты в очередь `payment_requests`;
   * идемпотентная обработка результатов оплаты из очереди `payment_results` (`NEW` → `FINISHED` или `CANCELLED`).

3. **`payments_service` (`:8002` + `payments_db`)** — управление счетами и списание оплат:
   * создание счёта (`POST /accounts`, не более одного счёта на `user_id` — повторный запрос возвращает `409 Conflict`);
   * пополнение счёта (`POST /accounts/topup`) и просмотр баланса (`GET /accounts/balance`);
   * реализация **Transactional Inbox** + **Transactional Outbox** и **effectively exactly-once** списания за заказ;
   * потокобезопасное обновление баланса через оптимистичную блокировку **Compare-and-Swap (CAS)** по полю `version`.

---

## 2. Сценарий взаимодействия (создание заказа и автооплата)

Все синхронные операции (создание/пополнение/баланс счёта, список и статус заказов) обрабатываются напрямую через `API Gateway` → целевой сервис. Создание заказа запускает 6-шаговый асинхронный цикл:

1. **Transactional Outbox — часть 1 (`Orders Service`):** клиент отправляет `POST /orders` с заголовком `X-User-Id`. В рамках **одной транзакции PostgreSQL** в `orders_db` создаётся запись в таблице `orders` со статусом `NEW` и задача `payment_requested` в таблице `outbox_messages`. Клиент сразу получает `201 Created` (статус `NEW`).
2. **Transactional Outbox — часть 2 (`Orders Service`):** фоновый поток `Outbox Publisher` вычитывает неотправленные записи (`WHERE sent_at IS NULL FOR UPDATE SKIP LOCKED`), публикует их в durable-очередь RabbitMQ `payment_requests` с подтверждением брокера (`confirm_delivery`) и проставляет `sent_at`.
3. **Transactional Inbox — часть 1 (`Payments Service`):** фоновый `Inbox Consumer` читает сообщение из `payment_requests`, записывает его в таблицу `inbox_messages` с `UNIQUE(message_id)` (`ON CONFLICT (message_id) DO NOTHING`) и отправляет ручной `basic_ack` в RabbitMQ **только после коммита в `payments_db`**.
4. **Transactional Inbox — часть 2 + Transactional Outbox — часть 1 (`Payments Service`):** фоновый `Inbox Processor` в рамках **одной транзакции PostgreSQL**:
   * блокирует необработанную запись (`FOR UPDATE SKIP LOCKED`);
   * проверяет таблицу `processed_payments` по `order_id` — если заказ уже обрабатывался, повторное списание не выполняется;
   * при первом списании проверяет наличие счёта и достаточность средств и обновляет баланс через **CAS (`version`)**;
   * фиксирует итог (`SUCCEEDED` или `FAILED` с причиной) в `processed_payments`;
   * в той же транзакции записывает событие результата оплаты в `outbox_messages` и помечает запись в `inbox_messages` обработанной (`processed_at = NOW()`).
5. **Transactional Outbox — часть 2 (`Payments Service`):** фоновый `Outbox Publisher` отправляет событие из `outbox_messages` в durable-очередь `payment_results` (с `confirm_delivery`) и фиксирует `sent_at`.
6. **Идемпотентное обновление статуса (`Orders Service`):** фоновый `Results Consumer` получает событие из `payment_results`, выполняет `UPDATE orders SET status = ... WHERE id = %s AND status = 'NEW'` и отправляет `basic_ack` после коммита. Статус заказа становится `FINISHED` (оплата прошла) или `CANCELLED` (нет счёта / не хватает средств).

---

## 3. Паттерны обеспечения отказоустойчивости при асинхронном взаимодействии

### 3.1. Доставка `at-least-once` через RabbitMQ
* Обе очереди (`payment_requests`, `payment_results`) объявлены как **`durable=True`**, а все сообщения публикуются как **`delivery_mode=2` (persistent)** — при перезапуске брокера сообщения сохраняются на диске (`rabbitmq_data`).
* Публикация в `Outbox Publisher` выполняется с включённым **`channel.confirm_delivery()`**: `sent_at` в БД проставляется только после того, как брокер подтвердил приём сообщения.
* Консюмеры работают с **`auto_ack=False`**: подтверждение `basic_ack` отправляется только после успешного `conn.commit()` в PostgreSQL. При сбое БД или падении воркера сообщение возвращается в очередь (`basic_nack(..., requeue=True)` или redelivery брокером).

### 3.2. Transactional Outbox (`Orders Service` и `Payments Service`)
Решает проблему **dual-write** (когда запись в БД уже прошла, а отправка в брокер упала, либо наоборот):
* Бизнес-изменение и запись в `outbox_messages` всегда коммитятся **атомарно в одной локальной транзакции**.
* Если RabbitMQ временно недоступен, `POST /orders` продолжает безотказно принимать заказы, а `Outbox Publisher` автоматически переподключится к брокеру и доставит накопившиеся задачи, как только RabbitMQ поднимется.

### 3.3. Transactional Inbox и семантика `effectively exactly-once` (`Payments Service`)
При доставке `at-least-once` одно и то же событие может прийти дважды (например, если сервис упал между коммитом и `basic_ack`). Двухуровневая защита гарантирует списание **не более одного раза за заказ**:
1. **Дедупликация на уровне транспорта (`inbox_messages.message_id` — `PRIMARY KEY`):** повторная доставка того же сообщения игнорируется через `INSERT ... ON CONFLICT (message_id) DO NOTHING`.
2. **Бизнес-идемпотентность по заказу (`processed_payments.order_id` — `PRIMARY KEY`):** даже если в очередь попадёт дубликат события оплаты для того же `order_id` с новым `message_id`, `Inbox Processor` найдёт запись в `processed_payments`, **не спишет деньги повторно** и просто повторно опубликует исходный результат в `outbox_messages`.

### 3.4. Защита баланса от параллельных операций — Compare-and-Swap (CAS)
В таблице `accounts` хранится `balance NUMERIC(18, 2) CHECK (balance >= 0)` и монотонный счётчик `version INTEGER`.
Любое изменение баланса (пополнение `topup_account` и списание `_debit_with_cas`) выполняется оптимистично:
```sql
UPDATE accounts
SET balance = %s,
    version = version + 1,
    updated_at = NOW()
WHERE user_id = %s AND version = %s
RETURNING balance;
```
*(при списании добавляется условие `AND balance >= %s`)*.

Если два параллельных запроса прочитали одну и ту же версию `version`, обновление применится ровно у одного из них; второй получит 0 изменённых строк, перечитает актуальные `balance` и `version` и повторит операцию (до `MAX_CAS_RETRIES = 25` с небольшим случайным джиттером). Потерянные обновления (`lost update`) и уход баланса в минус исключены.

### 3.5. Идемпотентность обновления статуса заказа (`Orders Service`)
Переход статуса в `Orders Service` разрешён строго из начального состояния `NEW` (`WHERE id = %s AND status = 'NEW'`). Повторное событие в очереди `payment_results` не меняет уже завершённый заказ (`FINISHED` / `CANCELLED`), поэтому отдельный Inbox на стороне `Orders Service` не требуется.

### 3.6. Устойчивость к падению компонентов
* **Падение `RabbitMQ`:** заказы и счета продолжают сохраняться в PostgreSQL; все воркеры выполняют автоматический реконнект и после восстановления брокера доотправляют накопившийся Outbox.
* **Падение `Payments Service`:** заказы создаются в `Orders Service` и ждут оплаты в очереди `payment_requests` / Outbox; после старта `Payments Service` все отложенные заказы автоматически дооплачиваются.
* **Падение любого сервиса при синхронном HTTP-запросе:** `API Gateway` перехватывает сетевые ошибки и таймауты и возвращает клиенту структурированный JSON `503 Service Unavailable` / `504 Gateway Timeout`.

---

## 4. API и документация

Во всех запросах передаётся обязательный заголовок **`X-User-Id`** (идентификатор пользователя).

Через **API Gateway (`http://localhost:8000`)** доступны:

| Сервис | Метод и путь | Описание |
| :--- | :--- | :--- |
| System | `GET /health` | Проверка доступности шлюза, `orders_service` и `payments_service` |
| System | `GET /docs` | Интерактивная документация Swagger / OpenAPI |
| Payments | `POST /accounts` | Создать счёт пользователя (`201 Created`, повторно — `409 Conflict`) |
| Payments | `POST /accounts/topup` | Пополнить счёт на сумму `amount > 0` (CAS) |
| Payments | `GET /accounts/balance` | Получить текущий баланс и `version` счёта |
| Orders | `POST /orders` | Создать заказ (`amount > 0`, `description`) и асинхронно запустить оплату |
| Orders | `GET /orders` | Получить список всех заказов пользователя |
| Orders | `GET /orders/{order_id}` | Получить статус и детали конкретного заказа |

Также в репозитории лежит готовая коллекция Postman v2.1.0: **`postman/vyshmarket_collection.json`**.

---

## 5. Запуск и тестирование

### Запуск всей системы

Из корня проекта выполните:

```bash
docker compose up --build
```

*(или в фоновом режиме `docker compose up --build -d` и проверка статуса `docker compose ps`)*

После запуска доступны:
* **Swagger API Gateway:** `http://localhost:8000/docs`
* **Swagger Orders / Payments напрямую:** `http://localhost:8001/docs` и `http://localhost:8002/docs`
* **RabbitMQ Management UI:** `http://localhost:15672` (логин/пароль: `guest` / `guest`)

### Запуск автоматических интеграционных тестов

При запущенном `docker compose` выполните (сторонние Python-пакеты не требуются):

```bash
python3 -m unittest discover -s tests -v
```

Набор из 7 интеграционных тестов автоматически проверяет:
1. доступность шлюза и обоих сервисов (`/health`);
2. ограничение «не более одного счёта на пользователя» (`409 Conflict`);
3. полный асинхронный цикл успешной оплаты (`NEW` → `FINISHED`, корректное списание баланса);
4. отмену заказа при недостатке средств (`CANCELLED`, баланс не меняется);
5. отмену заказа при отсутствии счёта (`CANCELLED`);
6. **защиту от дубликатов сообщений** (прямой вброс дублирующих событий с одинаковым и разными `message_id` в очередь RabbitMQ `payment_requests` — деньги списываются ровно один раз);
7. **параллельные операции по балансу (CAS)** — 10 одновременных пополнений + смешанный параллельный поток из 5 пополнений и 5 заказов (итоговый баланс и `version` сходятся точно).

---

## 6. Структура проекта

```text
.
├── api_gateway/
│   ├── app/
│   │   ├── __init__.py
│   │   ├── clients.py       # HTTP-клиенты маршрутизации и обработка отказов
│   │   └── main.py          # Тонкий роутер FastAPI + Swagger
│   ├── Dockerfile
│   └── requirements.txt
├── orders_service/
│   ├── app/
│   │   ├── __init__.py
│   │   ├── db.py            # Инициализация orders_db (orders, outbox_messages)
│   │   ├── main.py          # REST API заказов + lifespan воркеров
│   │   ├── repository.py    # Атомарное создание заказа + Outbox, идемпотентный апдейт
│   │   ├── schemas.py
│   │   └── workers.py       # Outbox Publisher + Results Consumer
│   ├── Dockerfile
│   └── requirements.txt
├── payments_service/
│   ├── app/
│   │   ├── __init__.py
│   │   ├── db.py            # Инициализация payments_db (accounts, inbox/outbox, processed_payments)
│   │   ├── main.py          # REST API счетов + lifespan воркеров
│   │   ├── repository.py    # CAS (version), Inbox дедупликация, Outbox запись
│   │   ├── schemas.py
│   │   └── workers.py       # Inbox Consumer + Inbox Processor + Outbox Publisher
│   ├── Dockerfile
│   └── requirements.txt
├── postman/
│   └── vyshmarket_collection.json
├── tests/
│   └── test_integration.py
├── docker-compose.yml
├── .gitignore
└── README.md
```
---

## 7. Роль ИИ в решении

* **Роль ИИ-помощника:** Помощь в декомпозиции архитектуры микросервисов и таблиц БД, генерация шаблонного кода FastAPI-роутов, Pydantic-схем, фоновых воркеров `pika` (Outbox/Inbox), коллекции Postman (`postman/vyshmarket_collection.json`) и набора интеграционных тестов (`tests/test_integration.py`).
* **Что сделано и переработано самостоятельно:**
  * Выбор стека под требования асинхронности и конкурентного доступа (`RabbitMQ` вместо тяжёлой Kafka и два изолированных `PostgreSQL 16` вместо SQLite для честной проверки параллельных транзакций и CAS);
  * Проработка двухуровневой гарантии `effectively exactly-once` (`inbox_messages.message_id` + `processed_payments.order_id`), оптимистичной блокировки баланса через `version` (CAS) и изоляции `API Gateway` строго на уровне маршрутизации;
  * Развёртывание и отладка 6 контейнеров в Docker Desktop на macOS, устранение сетевых проблем при загрузке базовых образов (`docker logout` и последовательный `docker pull` для `postgres:16-alpine` и `rabbitmq:3-management-alpine`, раздельная сборка сервисов);
  * Сквозная ручная проверка API через `curl` и браузер (Swagger UI, RabbitMQ Management UI), а также прогон и верификация всех 7 интеграционных тестов (включая вброс дубликатов сообщений в очередь и параллельную CAS-нагрузку на баланс).