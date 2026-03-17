import asyncio
import pytest

from nexus_mq.backpressure.flow_control import (
    FlowController,
    FlowControlConfig,
    FlowControlState,
)
from nexus_mq.backpressure.rate_limiter import (
    TokenBucketRateLimiter,
    SlidingWindowRateLimiter,
)


@pytest.mark.asyncio
async def test_flow_controller_state_transitions():
    config = FlowControlConfig(
        max_buffer_size=100,
        high_watermark=0.8,
        low_watermark=0.5,
    )
    fc = FlowController(config)
    state = fc.get_state("t", 0)
    assert state == FlowControlState.OPEN

    for _ in range(80):
        await fc.record_produce("t", 0, count=1)
    assert fc.get_state("t", 0) == FlowControlState.THROTTLED


@pytest.mark.asyncio
async def test_high_low_watermark_behavior():
    config = FlowControlConfig(
        max_buffer_size=100,
        high_watermark=0.8,
        low_watermark=0.5,
    )
    fc = FlowController(config)
    await fc.record_produce("t", 0, count=85)
    assert fc.get_state("t", 0) == FlowControlState.THROTTLED

    await fc.record_consume("t", 0, count=40)
    assert fc.get_state("t", 0) == FlowControlState.OPEN


@pytest.mark.asyncio
async def test_flow_controller_blocked_at_full():
    config = FlowControlConfig(max_buffer_size=10, credit_initial=10000)
    fc = FlowController(config)
    await fc.record_produce("t", 0, count=10)
    assert fc.get_state("t", 0) == FlowControlState.BLOCKED


@pytest.mark.asyncio
async def test_token_bucket_acquire():
    limiter = TokenBucketRateLimiter(rate_per_second=1000.0, burst_size=10)
    result = await limiter.acquire(permits=5, timeout=1.0)
    assert result is True
    assert limiter.available_tokens < 10


@pytest.mark.asyncio
async def test_sliding_window_rate_limiter():
    limiter = SlidingWindowRateLimiter(rate_per_second=100.0, window_seconds=1.0)
    for _ in range(50):
        result = await limiter.acquire(permits=1, timeout=0.1)
        assert result is True
    assert limiter.current_count == 50


@pytest.mark.asyncio
async def test_token_bucket_exhaustion():
    limiter = TokenBucketRateLimiter(rate_per_second=1.0, burst_size=2)
    assert await limiter.acquire(permits=2, timeout=0.1) is True
    assert await limiter.acquire(permits=1, timeout=0.05) is False


def test_token_bucket_try_acquire():
    limiter = TokenBucketRateLimiter(rate_per_second=1000.0, burst_size=5)
    assert limiter.try_acquire(3) is True
    assert limiter.try_acquire(3) is False


@pytest.mark.asyncio
async def test_flow_control_pause_resume():
    config = FlowControlConfig(max_buffer_size=100)
    fc = FlowController(config)
    await fc.pause_partition("t", 0)
    assert fc.is_paused("t", 0) is True
    assert fc.get_state("t", 0) == FlowControlState.BLOCKED

    await fc.resume_partition("t", 0)
    assert fc.is_paused("t", 0) is False
    assert fc.get_state("t", 0) == FlowControlState.OPEN


@pytest.mark.asyncio
async def test_sliding_window_exhaustion():
    limiter = SlidingWindowRateLimiter(rate_per_second=5.0, window_seconds=1.0)
    for _ in range(5):
        assert await limiter.acquire(permits=1, timeout=0.1) is True
    assert await limiter.acquire(permits=1, timeout=0.05) is False
