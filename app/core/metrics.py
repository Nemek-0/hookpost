"""Метрики Prometheus (отдаются на /metrics через prometheus-fastapi-instrumentator).

HTTP-метрики (RPS, латентность, статусы) даёт сам instrumentator, здесь — предметные:
- hookpost_deliveries_total{status} — доставки, дошедшие до терминального статуса;
- hookpost_delivery_attempts_total{result} — исходы отдельных попыток;
- hookpost_delivery_attempt_duration_seconds — длительность попытки;
- hookpost_deliveries_queue_size — сколько доставок ждёт отправки (pending + retrying).
"""

from prometheus_client import Counter, Gauge, Histogram

DELIVERIES_TOTAL = Counter(
    "hookpost_deliveries_total",
    "Deliveries that reached a terminal status",
    ["status"],
)
DELIVERY_ATTEMPTS_TOTAL = Counter(
    "hookpost_delivery_attempts_total",
    "Webhook delivery attempts by result",
    ["result"],
)
DELIVERY_ATTEMPT_DURATION_SECONDS = Histogram(
    "hookpost_delivery_attempt_duration_seconds",
    "Duration of a single webhook delivery attempt",
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)
DELIVERIES_QUEUE_SIZE = Gauge(
    "hookpost_deliveries_queue_size",
    "Deliveries waiting to be delivered (pending + retrying)",
)
