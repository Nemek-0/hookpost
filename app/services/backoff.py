"""Расписание ретраев: 1м, 5м, 30м, 2ч, 6ч, 24ч + jitter."""

import random

BASE_DELAYS_SECONDS: tuple[int, ...] = (60, 300, 1800, 7200, 21600, 86400)


def next_delay(
    attempt: int,
    *,
    jitter_ratio: float = 0.1,
    rng: random.Random | None = None,
) -> float:
    """Задержка перед следующей попыткой.

    attempt — номер только что завершившейся попытки (1-based):
    attempt=1 -> первая пауза (60с), дальше по возрастанию.
    """
    if attempt < 1:
        raise ValueError("attempt must be >= 1")

    base = BASE_DELAYS_SECONDS[min(attempt - 1, len(BASE_DELAYS_SECONDS) - 1)]
    jitter = base * jitter_ratio
    random_source = rng if rng is not None else random
    return base + random_source.uniform(-jitter, jitter)
