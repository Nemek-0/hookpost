import random

import pytest

from app.services.backoff import BASE_DELAYS_SECONDS, next_delay


def test_first_delay_is_about_a_minute() -> None:
    assert 54 <= next_delay(1, rng=random.Random(0)) <= 66


def test_delays_grow_with_attempts() -> None:
    rng = random.Random(42)
    delays = [next_delay(attempt, rng=rng) for attempt in range(1, len(BASE_DELAYS_SECONDS) + 1)]

    assert delays == sorted(delays)


def test_caps_at_last_base_delay() -> None:
    assert next_delay(1000, rng=random.Random(1)) <= BASE_DELAYS_SECONDS[-1] * 1.1


def test_rejects_non_positive_attempt() -> None:
    with pytest.raises(ValueError):
        next_delay(0)
