# Hookpost

Надёжная доставка вебхуков: at-least-once, HMAC-подписи, ретраи с экспоненциальным backoff,
dead-letter queue и replay.

> **Статус:** в разработке. Готово: API приёма событий (auth, endpoints, идемпотентность),
> модель доставок и миграции. В работе: воркер доставки, DLQ/replay, дашборд.

## Зачем

Клиент отправляет событие одним `POST /v1/events`, Hookpost находит его endpoints и доставляет
событие с гарантией at-least-once: ретраи, подпись, лог попыток и возможность переиграть доставку.

## Стек

- Python 3.12, FastAPI, Pydantic v2
- SQLAlchemy 2.0 (async) + asyncpg, Alembic
- PostgreSQL как очередь (`FOR UPDATE SKIP LOCKED`), Redis — для rate limiting
- httpx, structlog, Prometheus
- uv, ruff, mypy, pytest + testcontainers

## Архитектура

```mermaid
flowchart LR
    C[Client] -->|POST /v1/events| API[FastAPI]
    API -->|одна транзакция| DB[(Postgres)]
    W[Worker] -->|SKIP LOCKED| DB
    W -->|POST + HMAC| E[Client endpoint]
    E -->|2xx| W
```

Подробности решений — в [docs/adr](docs/adr).

## Структура

```
app/
  main.py               # create_app, lifespan, /metrics
  api/
    deps.py             # SessionDep, TenantDep (Bearer API-ключ)
    v1/                 # events, endpoints, deliveries, health
  cli.py                # python -m app.cli create-tenant "Demo"
  core/                 # config, logging, security
  db/                   # Base, engine, session
  models/               # Tenant, Endpoint, Event, Delivery, DeliveryAttempt
  schemas/              # Pydantic-схемы запросов/ответов
  services/             # signing, backoff, ssrf, delivery
  worker/               # poller, dispatcher (python -m app.worker)
migrations/             # Alembic-миграции
tests/                  # unit + integration
sink/                   # фейковый получатель для e2e и демо
docs/adr/               # архитектурные решения
```

## Быстрый старт

```bash
cp .env.example .env
uv sync
docker compose up -d db redis
uv run alembic upgrade head
uv run uvicorn app.main:app --reload
```

Проверка:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/ready
open http://localhost:8000/docs
```

Создать тенанта и получить API-ключ (показывается один раз):

```bash
uv run python -m app.cli create-tenant "Demo"
# -> api_key: hp_...
```

Пример работы с API:

```bash
KEY=hp_...   # ключ из предыдущего шага

# 1. Зарегистрировать endpoint, куда доставлять события
curl -X POST http://localhost:8000/v1/endpoints \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"url":"http://localhost:9000/hook","event_types":["invoice.paid"]}'

# 2. Отправить событие (Idempotency-Key защищает от дублей при ретраях клиента)
curl -X POST http://localhost:8000/v1/events \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-42" \
  -d '{"type":"invoice.paid","payload":{"order_id":42,"amount":1000}}'
# -> 202 {"id":"...","delivery_count":1,...}; повтор с тем же ключом -> 200 и тот же id

# 3. Посмотреть событие и его доставки
curl http://localhost:8000/v1/events/<event_id> -H "Authorization: Bearer $KEY"

# 4. Список доставок: фильтры status/endpoint_id/event_id + keyset-курсор
curl "http://localhost:8000/v1/deliveries?status=failed&limit=50" -H "Authorization: Bearer $KEY"
# -> {"items":[...],"next_cursor":"..."}; следующая страница — ?cursor=<next_cursor>

# 5. Переиграть доставку (из DLQ или успешную) — вернётся в pending
curl -X POST http://localhost:8000/v1/deliveries/<delivery_id>/replay -H "Authorization: Bearer $KEY"
```

Всё в Docker (api + worker + db + redis + sink):

```bash
docker compose up --build
```

## Команды

| Что | Как |
|---|---|
| Зависимости | `uv sync` |
| Линтер | `uv run ruff check .` |
| Форматирование | `uv run ruff format .` |
| Типы | `uv run mypy app` |
| Тесты | `uv run pytest` |
| Миграция | `uv run alembic revision --autogenerate -m "..."` |
| Применить миграции | `uv run alembic upgrade head` |
| Воркер | `uv run python -m app.worker` |

## Roadmap

- [x] Каркас: конфиг, БД, модели, миграции
- [x] HMAC-подписи и верификация (+ тесты)
- [x] Расписание backoff (+ тесты)
- [x] SSRF-защита (+ тесты)
- [x] Auth по API-ключу (tenants): ключ показывается один раз, в БД — HMAC-хэш
- [x] `POST /v1/events` с идемпотентностью (`Idempotency-Key`, `ON CONFLICT DO NOTHING`),
      событие + доставки одной транзакцией; endpoints CRUD + rotate-secret
- [x] CI (GitHub Actions: ruff + mypy + pytest)
- [x] `GET /v1/deliveries` (фильтры, keyset-курсор) и `POST /v1/deliveries/{id}/replay`
- [ ] Poller + dispatcher с `SKIP LOCKED`; подпись и SSRF при доставке; DLQ
- [ ] Дашборд доставок
- [ ] Деплой и нагрузочный тест (Locust), цифры в README
