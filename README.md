# Hookpost

Надёжная доставка вебхуков: at-least-once, HMAC-подписи, ретраи с экспоненциальным backoff,
dead-letter queue и replay.

> **Статус:** в разработке. Готово: API приёма событий (auth, endpoints, идемпотентность),
> воркер доставки (SKIP LOCKED, HMAC, SSRF, ретраи с backoff, DLQ + replay),
> наблюдаемость (request_id, метрики Prometheus, rate limiting в Redis, `/v1/dlq`,
> `/v1/stats`, retention попыток). В работе: дашборд, деплой.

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
    API -->|token bucket| R[(Redis)]
    W[Worker] -->|SKIP LOCKED| DB
    W -->|POST + HMAC| E[Client endpoint]
    E -->|2xx| W
    P[Prometheus] -->|GET /metrics| API
    P -->|GET /metrics :9100| W
```

Подробности решений — в [docs/adr](docs/adr).

## Доставка

Воркер (`python -m app.worker`) — отдельный процесс из того же образа, что и API:

1. **Recovery**: доставки в `delivering` с истёкшим `locked_until` возвращаются в очередь
   (или в `failed`, если попытки исчерпаны).
2. **Захват пачки**: `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED LIMIT batch)`
   → `status='delivering'`, `attempts += 1`, `locked_until = now() + lease`.
   Несколько воркеров берут разные строки; lease восстанавливает работу после падения.
3. **Отправка**: `POST` на URL endpoint'а (httpx, таймауты, без редиректов, без прокси из
   окружения), SSRF-проверка перед каждой попыткой + пиннинг проверенного IP на уровне
   TCP-коннекта (см. «Безопасность и лимиты»), подпись
   `X-Signature: t=<unix>,v1=<hmac_sha256(secret, "{t}.{body}")>`.

Тело вебхука — компактный JSON:

```json
{"id":"<event uuid>","type":"invoice.paid","created_at":"2026-01-02T03:04:05+00:00","data":{"order_id":42}}
```

Заголовки: `X-Signature`, `X-Event-Id`, `X-Event-Type`, `X-Attempt`, `User-Agent: Hookpost/0.1`.

Классификация результата:

| Ответ | Итог |
|---|---|
| 2xx | `succeeded` |
| 408, 429, 5xx, таймаут, сетевая ошибка | `retrying` с backoff 1м → 5м → 30м → 2ч → 6ч → 24ч (±10% jitter); после `delivery_max_attempts` — `failed` |
| прочие 4xx, 3xx, unsafe URL (SSRF) | `failed` сразу, без ретраев |

`failed` — это DLQ: воркер такие доставки не трогает, переиграть можно через
`POST /v1/deliveries/{id}/replay` (сброс в `pending`, `attempts=0`). Каждая попытка пишется
в `delivery_attempts` (код, ошибка, длительность). Гарантия — **at-least-once**: получатель
должен быть готов к дублю (дедупликация по `event.id` из тела или `X-Event-Id`).

## Безопасность и лимиты

- **SSRF и DNS rebinding**: только `http`/`https`, редиректы не выполняются, прокси из
  окружения отключены (`trust_env=False`). Хост проверяется по DNS: **все** полученные адреса
  должны быть публичными (`ip.is_global` + исключение multicast/reserved — закрывает loopback,
  RFC1918, link-local, CGNAT `100.64/10`, IPv4-mapped private, NAT64 и т.п.). При доставке
  `PinnedNetworkBackend` (`app/services/delivery.py`) резолвит имя непосредственно перед
  TCP-коннектом, проверяет адреса и подключается к проверенному IP; `Host` и TLS SNI/проверка
  сертификата остаются на исходном имени. Поэтому DNS rebinding между проверкой и коннектом
  не проходит: перерезолв на приватный адрес завершает попытку `unsafe url` без запроса.
  `ALLOW_PRIVATE_ENDPOINTS=true` (пропускает пиннинг) — только для локальной разработки и тестов.
- **Лимит тела запроса**: `MAX_REQUEST_BODY_BYTES` (по умолчанию 1 МиБ; `<= 0` — выключить).
  `BodySizeLimitMiddleware` сначала проверяет `Content-Length`, а для chunked-запросов считает
  реально прочитанные байты; при превышении — `413 {"detail":"Request body too large"}`
  (с `X-Request-ID`).
- **Прод-конфиг**: при `ENVIRONMENT=production` сервис не стартует с дефолтным
  `API_KEY_PEPPER=change-me-in-production`. `DOCS_ENABLED=false` отключает `/docs`, `/redoc`
  и `/openapi.json`. `/metrics` (API и воркера) не аутентифицируется — в проде закрывается
  сетью/reverse proxy; воркер по умолчанию слушает `WORKER_METRICS_HOST=127.0.0.1`
  (в docker-compose — `0.0.0.0`, чтобы порт 9100 был доступен для скрейпа).
- **Согласованность конфига воркера**: при старте проверяется
  `DELIVERY_BATCH_SIZE <= DELIVERY_MAX_CONCURRENCY` (хвост пачки не должен ждать семафор
  дольше lease) и `DELIVERY_LOCK_TIMEOUT > DELIVERY_TOTAL_TIMEOUT`. Время в очереди
  (`next_attempt_at` после ретрая, replay, cutoff retention) считается по часам БД
  (`func.now()`), а не по часам воркеров.

## Наблюдаемость и эксплуатация

- **Request ID**: API принимает `X-Request-ID` (до 64 символов) или генерирует свой и возвращает
  его в ответе. ID попадает в structlog-контекст, поэтому все события запроса
  (`event.accepted`, `request.completed` и т.п.) логируются с ним.
- **Метрики** — два таргета для Prometheus, потому что процессы разные:
  - API `GET /metrics` — HTTP-метрики от `prometheus-fastapi-instrumentator`
    (`http_requests_total`, `http_request_duration_seconds` и т.п.);
  - воркер `GET /metrics` на `WORKER_METRICS_PORT` (по умолчанию 9100; `0` — выключить) и
    `WORKER_METRICS_HOST` (по умолчанию `127.0.0.1`; в compose — `0.0.0.0`) —
    предметные метрики доставок:
    - `hookpost_deliveries_total{status}` — доставки, дошедшие до терминального статуса;
    - `hookpost_delivery_attempts_total{result}` — исходы отдельных попыток;
    - `hookpost_delivery_attempt_duration_seconds` — гистограмма длительности попытки;
    - `hookpost_deliveries_queue_size` — сколько доставок ждёт отправки (`pending + retrying`).
- **Rate limiting**: token bucket на тенанта в Redis (один Lua-скрипт: атомарно читает/пишет
  bucket и берёт время из Redis `TIME`, поэтому часы API-инстансов не важны). По умолчанию
  20 событий/с, burst 40 (`RATE_LIMIT_EVENTS_PER_SECOND`, `RATE_LIMIT_EVENTS_BURST`; `<= 0` —
  выключить). При превышении — `429` с `Retry-After`. Если Redis недоступен, лимитер
  работает fail-open: приём событий важнее, факт пишется в лог.
- **DLQ**: `GET /v1/dlq` — доставки со `status=failed`, те же фильтры и keyset-курсор, что у
  `/v1/deliveries`; повтор — `POST /v1/deliveries/{id}/replay`.
- **Статистика**: `GET /v1/stats?since=...&until=...` (по умолчанию последние 24 часа) —
  события, доставки по статусам, `in_flight`, `success_rate`, число попыток и
  `p95_attempt_ms` (`percentile_cont(0.95)`). Например:

  ```bash
  curl "http://localhost:8000/v1/stats?since=2026-01-01T00:00:00Z&until=2026-01-02T00:00:00Z" \
    -H "Authorization: Bearer $KEY"
  # {"since":"...","until":"...","events":120,"deliveries":240,"succeeded":235,"failed":4,
  #  "in_flight":1,"success_rate":0.9833,"attempts":251,"p95_attempt_ms":184.2}
  ```

- **Retention**: воркер удаляет записи `delivery_attempts` старше
  `DELIVERY_ATTEMPT_RETENTION_DAYS` (по умолчанию 30) при старте и раз в
  `DELIVERY_CLEANUP_INTERVAL_SECONDS` (по умолчанию 3600). Сами события и доставки не чистятся.

## Структура

```
app/
  main.py               # create_app, lifespan, /metrics, middleware (request_id, лимит тела)
  api/
    deps.py             # SessionDep, TenantDep (Bearer API-ключ), enforce_event_rate_limit
    v1/                 # events, endpoints, deliveries (+ /dlq), stats, health
  cli.py                # python -m app.cli create-tenant "Demo"
  core/                 # config (fail-fast валидаторы), logging, security, middleware, metrics, redis
  db/                   # Base, engine, session
  models/               # Tenant, Endpoint, Event, Delivery, DeliveryAttempt
  schemas/              # Pydantic-схемы запросов/ответов
  services/             # signing, backoff, ssrf (is_global + DNS), delivery (httpx, pinned IP), rate_limit
  worker/               # python -m app.worker
    queue.py            # claim_batch (SKIP LOCKED + lease), recover_stale_deliveries
    dispatcher.py       # параллельная отправка, record_result (+ delivery_attempts), метрики
    poller.py           # цикл воркера, /metrics на отдельном порту, graceful shutdown
    maintenance.py      # purge_expired_attempts (retention по индексу created_at)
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

Воркер доставки и фейковый получатель — в отдельных терминалах:

```bash
uv run python -m app.worker
uv run uvicorn sink.main:app --port 9000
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

# 6. DLQ (только failed) и сводка за сутки
curl "http://localhost:8000/v1/dlq?limit=50" -H "Authorization: Bearer $KEY"
curl "http://localhost:8000/v1/stats" -H "Authorization: Bearer $KEY"

# 7. Метрики Prometheus: HTTP — у API, доставки — у воркера (порт 9100)
curl http://localhost:8000/metrics
curl http://localhost:9100/metrics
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
- [x] Воркер доставки: `SKIP LOCKED` + lease, recovery после падения воркера,
      httpx с таймаутами/лимитами, HMAC-подпись, SSRF перед каждой попыткой,
      ограничение чтения ответа, классификация 2xx/4xx/5xx, backoff, DLQ (`failed`),
      `delivery_attempts`, graceful shutdown по SIGTERM
- [x] Тесты воркера: unit (подпись, классификация, таймаут, сеть, SSRF, лимит чтения) +
      integration на Postgres: ретраи, DLQ, replay, истёкший lease, e2e через реальный
      uvicorn-sink
- [x] Наблюдаемость и эксплуатация: `X-Request-ID` в контексте structlog, метрики Prometheus
      (API `/metrics` — HTTP; воркер `/metrics` на 9100 — `hookpost_deliveries_total{status}`,
      `hookpost_delivery_attempts_total{result}`, гистограмма длительности,
      `hookpost_deliveries_queue_size`), token bucket rate limiting в Redis
      (429 + `Retry-After`, fail-open), `GET /v1/dlq`, `GET /v1/stats` (success rate, p95),
      retention `delivery_attempts` в воркере
- [x] Ревью-правки: пиннинг IP при TCP-коннекте (DNS rebinding), строгая проверка
      `is_global`, лимит тела запроса (413), индексы под keyset-пагинацию и retention,
      единые часы БД для очереди, fail-fast валидация конфига, `DOCS_ENABLED`,
      loopback по умолчанию для `/metrics` воркера
- [ ] Дашборд доставок
- [ ] Деплой и нагрузочный тест (Locust), цифры в README
