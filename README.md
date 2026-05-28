# Async Payments Processing Service

Тестовое задание: асинхронный микросервис обработки платежей с Outbox pattern и RabbitMQ.

## Стек

- FastAPI + Pydantic v2
- SQLAlchemy 2.0 (async) + PostgreSQL
- RabbitMQ + FastStream
- Alembic
- Docker + docker-compose

## Что реализовано

- `POST /api/v1/payments` с обязательными заголовками `X-API-Key` и `Idempotency-Key`
- `GET /api/v1/payments/{payment_id}` для получения статуса/деталей платежа
- Таблицы `payments` и `outbox`
- Outbox pattern:
  - при создании платежа событие пишется в `outbox` в той же транзакции
  - фоновый publisher в API публикует события в очередь `payments.new`
- Consumer:
  - читает `payments.new`
  - эмулирует внешний платежный шлюз (2-5 сек, 90% успеха / 10% ошибки)
  - обновляет статус в БД
  - отправляет webhook по URL клиента
- Retry:
  - webhook retry: 3 попытки, экспоненциальная задержка (1, 2, 4 сек)
  - retry обработки сообщения в consumer: 3 попытки
- DLQ:
  - очередь `payments.new` настроена с dead-letter exchange `payments.dlx`
  - после 3 неуспешных попыток сообщение отправляется в `payments.dlq`
- Idempotency:
  - повторный `POST` с тем же `Idempotency-Key` возвращает уже созданный платеж

## Структура

- `app/main.py` — API и фоновый outbox dispatcher
- `app/api/v1/payment_endpoints.py` — HTTP эндпоинты платежей
- `app/contracts/payment_contracts.py` — Pydantic-контракты API
- `app/domain/payment_types.py` — доменные enum-типы платежей
- `app/infrastructure/database/` — SQLAlchemy base/session
- `app/infrastructure/rabbitmq/` — broker и описание очередей RabbitMQ
- `app/processing/payment_consumer.py` — consumer платежей
- `app/services/payment_service.py` — бизнес-логика создания платежа
- `app/services/outbox_dispatcher.py` — публикация outbox событий
- `app/services/gateway_emulator.py` — эмуляция платежного шлюза
- `app/services/webhook_delivery.py` — доставка webhook с retry
- `app/db`, `app/messaging`, `app/schemas`, `app/workers` — совместимые обертки для старых импортов
- `alembic/versions/20260409_0001_init.py` — миграция схемы

## Быстрый старт

1. Запустить сервисы:

```bash
docker compose up --build
```

2. API будет доступно:

- FastAPI: `http://localhost:8000`
- Swagger: `http://localhost:8000/docs`
- RabbitMQ UI: `http://localhost:15672` (`guest/guest`)

## E2E smoke test

```bash
docker compose -f docker-compose.yml -f docker-compose.e2e.yml up --build --abort-on-container-exit --exit-code-from e2e e2e
```

Тест поднимает API, consumer, PostgreSQL, RabbitMQ, создает платеж, принимает webhook во временном HTTP-сервере и проверяет финальный статус платежа.

## Пример создания платежа

```bash
curl -X POST "http://localhost:8000/api/v1/payments" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: super-secret-api-key" \
  -H "Idempotency-Key: order-123" \
  -d '{
    "amount": 999.99,
    "currency": "RUB",
    "description": "Order #123",
    "metadata": {"order_id": 123, "customer_id": 42},
    "webhook_url": "https://webhook.site/your-id"
  }'
```

Ответ:

```json
{
  "payment_id": "uuid",
  "status": "pending",
  "created_at": "2026-04-09T16:00:00.000000+00:00"
}
```

## Пример получения платежа

```bash
curl -X GET "http://localhost:8000/api/v1/payments/<payment_id>" \
  -H "X-API-Key: super-secret-api-key"
```

## Переменные окружения

Используется `.env` (можно скопировать из `.env.example`):

- `API_KEY`
- `DATABASE_URL`
- `RABBIT_URL`
- `OUTBOX_PUBLISH_INTERVAL_SECONDS`
- `WEBHOOK_TIMEOUT_SECONDS`

## Примечания по production-подходу

- Выделены отдельные слои: API, service, repository, db.
- Outbox реализован с ретраями публикации и фиксацией ошибок.
- Consumer идемпотентен по состоянию платежа (`processed_at`, `webhook_delivered_at`).
- RabbitMQ очереди описаны в инфраструктурном слое, включая DLX/DLQ.
- Оба контейнера (`api`, `consumer`) применяют миграции перед запуском.
