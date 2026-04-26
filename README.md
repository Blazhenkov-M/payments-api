# Payments API

Асинхронный бэкенд приёма и обработки платежей: **Outbox** в PostgreSQL, **RabbitMQ**, идемпотентность и доставка **webhook** с retry и **DLQ**.

---

## 🚀 Быстрый старт без .env

```bash
make up
```

После запуска:

- API: `http://localhost:8000`
- Swagger: `http://localhost:8000/docs`
- RabbitMQ: `http://localhost:15672` (guest / guest)

Остановка: `make down`. Тесты: `make test`.

---

## Назначение

HTTP API создаёт платёж и кладёт событие в outbox. Дальше обработка идёт асинхронно: эмуляция шлюза, смена статуса в БД, отложенный HTTP **webhook** на URL клиента. Прямых внешних вызовов из обработчика API нет.

---

## Архитектура

Принцип — **at-least-once** (повторы сообщений допустимы, обработчики и БД **идемпотентны**). События не публикуются в **RabbitMQ** раньше, чем зафиксированы в БД: используется паттерн **Outbox** (транзакция «платёж + запись outbox»).

**Сквозной поток**

1. `POST /api/v1/payments` с `Idempotency-Key` — в одной транзакции создаётся платёж и запись outbox на топик `payments.new`.
2. **Outbox** в процессе **consumer** вычитывается и публикует сообщения в **RabbitMQ** (`payments.new`, при необходимости — `webhooks.send`).
3. Обработка `payments.new`: эмуляция шлюза (2–5 с, ~90% успех), обновление статуса, при заданном `webhook_url` — новая запись outbox на `webhooks.send`.
4. Сообщения `webhooks.send` в том же **consumer** превращаются в исходящий HTTP **webhook** (retry, затем при необходимости — DLQ). Повторная доставка на уровне БД сдерживается (успешный ответ фиксируется).

**Механизмы (кратко)**

| Механизм | Суть |
|----------|------|
| **Idempotency-Key** | Повтор запроса с тем же ключом не создаёт дубликат платежа. |
| **Outbox** | Событие в БД и бизнес-данные коммитятся вместе; публикация в брокер — отдельным шагом. |
| **Платёж** | Ошибки шлюза: до 3 попыток с экспоненциальной задержкой, затем DLQ `payments.dlq` и/или конечный статус в БД по логике обработчика. |
| **Webhook** | Очередь `webhooks.send`, retry, DLQ по умолчанию `webhooks.dlq` (см. `WEBHOOK_DLQ_QUEUE` в `docker-compose.yml`). |

**DLQ**

- **`payments.dlq`** — невалидные сообщения, отсутствие платежа, исчерпан retry на этапе «шлюза».
- **`webhooks.dlq`** — исчерпан retry HTTP-вызова к `webhook_url`.

---

## API

### Создание платежа

`POST /api/v1/payments`

Заголовки:

```text
X-API-Key: <api_key>
Idempotency-Key: <unique_key>
```

Тело:

```json
{
  "amount": "1250.00",
  "currency": "USD",
  "description": "Order #1001",
  "metadata": {
    "order_id": "1001"
  },
  "webhook_url": "https://example.com/webhook"
}
```

Ответы: **202 Accepted** — новый платёж; **200 OK** — повтор с тем же `Idempotency-Key` (тот же ресурс).

### Получение платежа

`GET /api/v1/payments/{payment_id}`

В ответе: `id`, сумма, валюта, описание, `metadata`, статус, `idempotency_key`, `webhook_url`, `failure_reason`, `webhook_delivered_at`, `created_at`, `processed_at` (детали — в **Swagger**).

**Статусы:** `pending` — в очереди; `succeeded` / `failed` — итог шлюза (в т.ч. после исчерпания retry, где применимо).

---

## Технологии

- FastAPI, Pydantic v2
- SQLAlchemy 2.0 (async), PostgreSQL
- RabbitMQ, FastStream
- Alembic
- Docker, docker compose

---

## Запуск

Нужны **Docker** и **Docker Compose**: `make up` — полный стек (API, **consumer**, **PostgreSQL**, **RabbitMQ**), миграции на старте контейнеров.

Для локального запуска используйте `make run-api`.

### Переменные окружения (справочно)

Все значения уже заданы в `docker-compose.yml`; вручную ничего создавать не нужно.

```env
API_KEY=test-api-key
DATABASE_URL=postgresql+asyncpg://postgres:postgres@postgres:5432/payments
RABBITMQ_URL=amqp://guest:guest@rabbitmq:5672/

OUTBOX_BATCH_SIZE=100
OUTBOX_POLL_INTERVAL_SECONDS=5
OUTBOX_MAX_PUBLISH_ATTEMPTS=5

WEBHOOK_TIMEOUT_SECONDS=10
WEBHOOK_MAX_ATTEMPTS=3
WEBHOOK_BACKOFF_BASE_SECONDS=2
WEBHOOK_DLQ_QUEUE=webhooks.dlq
```

---

## Почему так устроено

- **Outbox** — согласованность бизнес-записи и события, без гонок «сохранили в БД, не успели в брокер».
- **at-least-once** в **RabbitMQ** — стандартный компромисс; дубли гасятся идемпотентностью и полями в БД.
- **Webhook через очередь** — сбой HTTP не ломает коммит статуса платежа; retry изолирован от горячего пути API.

---

## Возможные улучшения

- tracing (OpenTelemetry)
- метрики (Prometheus, Grafana)
- circuit breaker на стороне **webhook**
- донастройка политик (jitter и т.п.)
- rate limiting **API**
- инструменты повторной обработки **DLQ**
