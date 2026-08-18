# Async Payment Processing Service

Микросервис асинхронной обработки платежей: принимает запрос на оплату,
эмулирует обращение к внешнему платёжному шлюзу через очередь сообщений и
уведомляет клиента о результате через webhook.

Тестовое задание, реализовано на FastAPI + SQLAlchemy 2.0 (async) +
PostgreSQL + RabbitMQ (FastStream) + Alembic.

## Архитектура

```
                 ┌──────────┐        outbox row          ┌───────────────┐
 client ───POST──▶   API    ├──── same DB transaction ────▶  outbox_events │
                 └────┬─────┘                              └───────┬───────┘
                       │ payment row                                │ polled by
                       ▼                                            ▼
                 ┌──────────┐                              ┌────────────────┐
                 │ payments │                              │ outbox_publisher│
                 │  (table) │◀─────────update status────────┤   (relay loop) │
                 └────┬─────┘                              └────────┬────────┘
                       ▲                                            │ publish
                       │                                            ▼
                       │                                   ┌─────────────────┐
                       │                                   │  RabbitMQ        │
                       │                                   │  payments.new    │
                       │                                   └────────┬────────┘
                       │                                            │ consume
                       │                                   ┌────────▼────────┐
                       └──────────update + webhook──────────┤    consumer     │
                                                             │ (gateway + hook)│
                                                             └────────┬────────┘
                                                                      │ POST
                                                                      ▼
                                                              client's webhook_url
```

**Паттерн Outbox.** `POST /api/v1/payments` записывает строку в `payments` и строку в 
`outbox_events` в рамках одной транзакции БД - благодаря этому событие "payment created" 
никогда не потеряется, даже если RabbitMQ будет недоступен в момент запроса. Отдельный 
процесс `outbox_publisher` опрашивает `outbox_events` (`SELECT ... FOR UPDATE SKIP LOCKED`, 
что позволяет запускать несколько экземпляров параллельно без дублирования публикаций), 
отправляет каждую ожидающую строку в RabbitMQ и отмечает её как опубликованную.

**Consumer (Консьюмер).** Один обработчик выполняет всю работу: вызывает (эмулируемый) шлюз, 
сохраняет результат в БД и отправляет вебхук. Вызовы шлюза и доставка вебхуков отслеживаются 
как два отдельных идемпотентных этапа (`status` против `webhook_delivered_at`) - сообщение можно 
безопасно доставить повторно, при этом шлюз никогда не будет вызван дважды, а сбой при отправке 
только лишь вебхука корректно запустит повторную попытку вместо того, чтобы быть проигнорированным 
ошибкой "this payment is already handled".

**Retry / DLQ (Повторы / Очередь отложенных сообщений).** При любом сбое консьюмер сам повторно 
отправляет сообщение (вместо автоматического механизма dead-lettering в RabbitMQ на основе nack) 
в одну из трёх очередей повтора с TTL 2с / 4с / 8с (экспоненциальный бэкофф), каждый раз увеличивая 
заголовок `x-retry-count`. Если сообщение падает с ошибкой 3 раза, оно отправляется в `payments.new.dlq`. 
Доставка вебхуков дополнительно имеет собственный внутренний цикл повторов (через `tenacity`, 
экспоненциальный бэкофф, вплоть до `WEBHOOK_MAX_ATTEMPTS` попыток) до того, как сработает внешний 
повтор на уровне всего сообщения.

**Идемпотентность.** Для `POST /api/v1/payments` требуется заголовок `Idempotency-Key`. Если 
платёж с таким ключом уже существует, возвращается существующий платёж (`200 OK`) вместо
 создания дубликата - никакого нового события в outbox, никакого нового сообщения.

## Стек

FastAPI · Pydantic v2 · SQLAlchemy 2.0 (async, asyncpg) · PostgreSQL ·
RabbitMQ (FastStream) · Alembic · Docker / docker-compose · httpx · tenacity

## Структура проекта

```
app/                    # FastAPI сервис (API слой)
  models/                payments, outbox_events (SQLAlchemy)
  schemas/                Pydantic модели запросов/ответов
  repositories/           тонкий слой запросов к БД
  services/               бизнес-логика (создание платежей, идемпотентность)
  api/v1/                 HTTP маршруты
  core/                   auth (X-API-Key), исключения
  messaging.py            общая топология RabbitMQ (эксчейнджи/очереди/DLQ)
  config.py, database.py, main.py
consumer/                процесс консьюмера RabbitMQ
  gateway.py               эмулируемый платежный шлюз (2-5с, 90% успеха)
  webhook.py                отправщик вебхуков с повторами tenacity
  handlers.py                двухэтапная логика обработки
  main.py                     FastStream приложение, маршрутизация повторов/DLQ
outbox_publisher/        процесс-ретранслятор outbox -> RabbitMQ
alembic/                 миграции
docker-compose.yml, Dockerfile
```

## Запуск

```bash
cp .env.example .env   # при необходимости поменять API_KEY и т.д.
docker compose up --build
```

Поднимаются: `postgres`, `rabbitmq` (management UI на `:15672`, guest/guest),
одноразовый `migrate` (прогоняет alembic), `api` (`:8000`), `consumer`,
`outbox_publisher`.

Проверка:

```bash
curl http://localhost:8000/health
```

Swagger UI: `http://localhost:8000/docs`.

### Локальный запуск без Docker

```bash
pip install -r requirements.txt
# поднять свои postgres/rabbitmq и прописать DATABASE_URL / RABBITMQ_URL в .env
alembic upgrade head
uvicorn app.main:app --reload &
python -m outbox_publisher.main &
python -m consumer.main &
```

## Примеры запросов

Создание платежа (обязательные заголовки: `X-API-Key`, `Idempotency-Key`):

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: super-secret-api-key" \
  -H "Idempotency-Key: order-42" \
  -H "Content-Type: application/json" \
  -d '{
        "amount": "100.50",
        "currency": "USD",
        "description": "Order #42",
        "metadata": {"order_id": "42"},
        "webhook_url": "https://your-service.example.com/webhooks/payments"
      }'
```

```
HTTP/1.1 202 Accepted
{"payment_id":"5e8665c2-...","status":"pending","created_at":"2026-08-17T06:55:56Z"}
```

Повторный запрос с тем же `Idempotency-Key` не создаёт новый платёж и
возвращает `200 OK` с тем же `payment_id`.

Получение статуса:

```bash
curl http://localhost:8000/api/v1/payments/5e8665c2-19d4-462f-9e6b-08064c490ccc \
  -H "X-API-Key: super-secret-api-key"
```

```json
{
  "payment_id": "5e8665c2-19d4-462f-9e6b-08064c490ccc",
  "amount": "100.50",
  "currency": "USD",
  "description": "Order #42",
  "metadata": {"order_id": "42"},
  "status": "succeeded",
  "webhook_url": "https://your-service.example.com/webhooks/payments",
  "gateway_reference": "gw_5e8665c2",
  "failure_reason": null,
  "created_at": "2026-08-17T06:55:56Z",
  "processed_at": "2026-08-17T06:55:58Z",
  "webhook_delivered_at": "2026-08-17T06:55:58Z"
}
```

Webhook, который получит `webhook_url`:

```json
{
  "payment_id": "5e8665c2-19d4-462f-9e6b-08064c490ccc",
  "status": "succeeded",
  "gateway_reference": "gw_5e8665c2",
  "error": null,
  "processed_at": "2026-08-17T06:55:58Z"
}
```

## Что проверено вручную

Проект поднимался и тестировался локально (реальные Postgres 16 + RabbitMQ
3.12, не только в Docker-конфигурации):

- `alembic upgrade head` / `downgrade base` - миграция накатывается и
  откатывается чисто, enum-типы создаются без конфликтов.
- Создание платежа → строка в `payments` и `outbox_events` в одной
  транзакции; `outbox_publisher` подхватывает и публикует событие в RabbitMQ,
  помечает `published`.
- Повтор запроса с тем же `Idempotency-Key` → `200 OK`, тот же `payment_id`,
  новый outbox-евент не создаётся.
- Полный happy path: API → outbox → RabbitMQ → consumer → эмуляция шлюза →
  обновление статуса в БД → доставка webhook.
- Недоступный `webhook_url`: сообщение уходит на retry (2s → 4s → 8s), шлюз
  вызывается **один раз**, повторно отправляется только webhook; после 3
  неудачных попыток сообщение оказывается в `payments.new.dlq`.
- Если `webhook_url` "оживает" в процессе retry-окна - доставка проходит,
  `webhook_delivered_at` проставляется, DLQ остаётся пустой.
- 400 при отсутствии `Idempotency-Key`, 401 при неверном `X-API-Key`, 404 при
  запросе несуществующего платежа.

## Известные упрощения (test assignment scope)

- API-ключ статический (один на весь сервис), без ротации/множества клиентов.
- Нет пагинации/листинга платежей (только create + get by id).
- outbox_publisher - один процесс с polling; для продакшена стоило бы
  рассмотреть `LISTEN/NOTIFY` или CDC (Debezium) вместо поллинга, но для упрощенного случая
  polling с `SKIP LOCKED` достаточен и уже поддерживает несколько инстансов.
- Нет отдельного admin-эндпоинта для просмотра/replay DLQ - сообщения можно
  инспектировать через RabbitMQ management UI (`:15672`).
