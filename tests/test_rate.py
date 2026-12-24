import pytest

from producer.rate import RateLimiter


def test_rate_limiter_waits_to_keep_target_spacing():
    now = [0.0]
    sleeps = []

    def clock():
        return now[0]

    def sleep(delay):
        sleeps.append(delay)
        now[0] += delay

    limiter = RateLimiter(2, clock=clock, sleeper=sleep)
    limiter.wait()
    limiter.wait()
    limiter.wait()
    assert sleeps == pytest.approx([0.5, 0.5])


def test_rate_limiter_rejects_non_positive_rate():
    with pytest.raises(ValueError, match="positive"):
        RateLimiter(0)

