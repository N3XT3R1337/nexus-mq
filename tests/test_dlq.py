import asyncio
import time
import pytest

from nexus_mq.dlq.dead_letter import DeadLetterQueue, DLQConfig
from nexus_mq.dlq.retry import RetryPolicy, RetryStrategy, CircuitBreaker, CircuitState, RetryManager


@pytest.mark.asyncio
async def test_dlq_route_failed_message():
    dlq = DeadLetterQueue(DLQConfig(max_retries=2))
    for _ in range(2):
        dlq.record_retry("msg-1")

    msg = await dlq.move_to_dlq(
        message_id="msg-1",
        original_topic="orders",
        original_partition=0,
        original_offset=42,
        key=b"key",
        value=b"payload",
        error_reason="deserialization failure",
    )
    assert msg.original_topic == "orders"
    assert msg.dlq_topic == "orders.dlq"
    assert msg.error_reason == "deserialization failure"


def test_dlq_topic_naming():
    dlq = DeadLetterQueue(DLQConfig(dlq_suffix=".dead"))
    assert dlq._dlq_topic_name("events") == "events.dead"

    dlq2 = DeadLetterQueue(DLQConfig(dlq_suffix=".dlq"))
    assert dlq2._dlq_topic_name("orders") == "orders.dlq"


@pytest.mark.asyncio
async def test_dlq_message_headers():
    dlq = DeadLetterQueue(DLQConfig(max_retries=1))
    dlq.record_retry("msg-1")
    msg = await dlq.move_to_dlq(
        message_id="msg-1",
        original_topic="t",
        original_partition=2,
        original_offset=10,
        key=None,
        value=b"v",
        error_reason="timeout",
    )
    assert msg.headers["x-dlq-original-topic"] == "t"
    assert msg.headers["x-dlq-original-partition"] == "2"
    assert msg.headers["x-dlq-original-offset"] == "10"
    assert msg.headers["x-dlq-error-reason"] == "timeout"
    assert "x-dlq-message-id" in msg.headers


def test_retry_policy_exponential_backoff():
    policy = RetryPolicy(
        strategy=RetryStrategy.EXPONENTIAL,
        base_delay_ms=100.0,
        max_delay_ms=10000.0,
        jitter=False,
    )
    d0 = policy.compute_delay(0)
    d1 = policy.compute_delay(1)
    d2 = policy.compute_delay(2)
    assert d0 == 100.0
    assert d1 == 200.0
    assert d2 == 400.0


def test_retry_policy_max_delay_cap():
    policy = RetryPolicy(
        strategy=RetryStrategy.EXPONENTIAL,
        base_delay_ms=1000.0,
        max_delay_ms=5000.0,
        jitter=False,
    )
    d10 = policy.compute_delay(10)
    assert d10 == 5000.0


def test_circuit_breaker_state_transitions():
    cb = CircuitBreaker(failure_threshold=3, recovery_timeout_ms=100.0, success_threshold=2)
    assert cb.state == CircuitState.CLOSED
    assert cb.allow_request() is True

    for _ in range(3):
        cb.record_failure()
    assert cb.state == CircuitState.OPEN
    assert cb.allow_request() is False

    time.sleep(0.15)
    assert cb.state == CircuitState.HALF_OPEN
    assert cb.allow_request() is True

    cb.record_success()
    cb.record_success()
    assert cb.state == CircuitState.CLOSED


@pytest.mark.asyncio
async def test_max_retries_enforcement():
    policy = RetryPolicy(max_retries=2, jitter=False)
    mgr = RetryManager(default_policy=policy)
    ok1 = await mgr.schedule_retry("m1", "t", 0, 0, None, b"v", attempt=0)
    assert ok1 is True
    ok2 = await mgr.schedule_retry("m1", "t", 0, 0, None, b"v", attempt=1)
    assert ok2 is True
    ok3 = await mgr.schedule_retry("m1", "t", 0, 0, None, b"v", attempt=2)
    assert ok3 is False


@pytest.mark.asyncio
async def test_handle_failed_message_moves_after_retries():
    dlq = DeadLetterQueue(DLQConfig(max_retries=2))
    result1 = await dlq.handle_failed_message("m1", "t", 0, 0, None, b"v", "err")
    assert result1 is None
    result2 = await dlq.handle_failed_message("m1", "t", 0, 0, None, b"v", "err")
    assert result2 is not None
    assert result2.dlq_topic == "t.dlq"


def test_retry_policy_linear():
    policy = RetryPolicy(
        strategy=RetryStrategy.LINEAR,
        base_delay_ms=100.0,
        linear_increment_ms=50.0,
        jitter=False,
    )
    assert policy.compute_delay(0) == 100.0
    assert policy.compute_delay(1) == 150.0
    assert policy.compute_delay(2) == 200.0
