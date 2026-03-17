import asyncio
import time
import random
import threading
from enum import Enum
from dataclasses import dataclass, field
from typing import Dict, Optional, Any, Callable, Awaitable, List
from collections import defaultdict


class RetryStrategy(Enum):
    EXPONENTIAL = "exponential"
    FIXED = "fixed"
    LINEAR = "linear"


class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class RetryPolicy:
    strategy: RetryStrategy = RetryStrategy.EXPONENTIAL
    max_retries: int = 3
    base_delay_ms: float = 1000.0
    max_delay_ms: float = 60000.0
    jitter: bool = True
    jitter_factor: float = 0.5
    linear_increment_ms: float = 1000.0
    retry_topic_template: str = "{topic}.retry.{attempt}"

    def compute_delay(self, attempt: int) -> float:
        if self.strategy == RetryStrategy.FIXED:
            delay = self.base_delay_ms
        elif self.strategy == RetryStrategy.LINEAR:
            delay = self.base_delay_ms + (attempt * self.linear_increment_ms)
        else:
            delay = self.base_delay_ms * (2 ** attempt)

        delay = min(delay, self.max_delay_ms)

        if self.jitter:
            jitter_range = delay * self.jitter_factor
            delay = delay + random.uniform(-jitter_range, jitter_range)
            delay = max(0.0, delay)

        return delay

    def get_retry_topic(self, topic: str, attempt: int) -> str:
        return self.retry_topic_template.format(topic=topic, attempt=attempt)


class CircuitBreaker:
    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout_ms: float = 30000.0,
        half_open_max_calls: int = 3,
        success_threshold: int = 3,
    ):
        self._failure_threshold = failure_threshold
        self._recovery_timeout_ms = recovery_timeout_ms
        self._half_open_max_calls = half_open_max_calls
        self._success_threshold = success_threshold
        self._state = CircuitState.CLOSED
        self._failure_count: int = 0
        self._success_count: int = 0
        self._half_open_calls: int = 0
        self._last_failure_time: float = 0.0
        self._lock = threading.Lock()
        self._total_trips: int = 0

    @property
    def state(self) -> CircuitState:
        with self._lock:
            if self._state == CircuitState.OPEN:
                elapsed = (time.monotonic() - self._last_failure_time) * 1000
                if elapsed >= self._recovery_timeout_ms:
                    self._state = CircuitState.HALF_OPEN
                    self._half_open_calls = 0
                    self._success_count = 0
            return self._state

    def allow_request(self) -> bool:
        state = self.state
        if state == CircuitState.CLOSED:
            return True
        if state == CircuitState.HALF_OPEN:
            with self._lock:
                if self._half_open_calls < self._half_open_max_calls:
                    self._half_open_calls += 1
                    return True
                return False
        return False

    def record_success(self) -> None:
        with self._lock:
            if self._state == CircuitState.HALF_OPEN:
                self._success_count += 1
                if self._success_count >= self._success_threshold:
                    self._state = CircuitState.CLOSED
                    self._failure_count = 0
                    self._success_count = 0
            elif self._state == CircuitState.CLOSED:
                self._failure_count = max(0, self._failure_count - 1)

    def record_failure(self) -> None:
        with self._lock:
            if self._state == CircuitState.HALF_OPEN:
                self._state = CircuitState.OPEN
                self._last_failure_time = time.monotonic()
                self._total_trips += 1
            elif self._state == CircuitState.CLOSED:
                self._failure_count += 1
                if self._failure_count >= self._failure_threshold:
                    self._state = CircuitState.OPEN
                    self._last_failure_time = time.monotonic()
                    self._total_trips += 1

    def reset(self) -> None:
        with self._lock:
            self._state = CircuitState.CLOSED
            self._failure_count = 0
            self._success_count = 0
            self._half_open_calls = 0

    @property
    def metrics(self) -> Dict[str, Any]:
        return {
            "state": self.state.value,
            "failure_count": self._failure_count,
            "total_trips": self._total_trips,
        }


@dataclass
class _PendingRetry:
    message_id: str
    topic: str
    partition: int
    offset: int
    key: Optional[bytes]
    value: bytes
    headers: Dict[str, str]
    attempt: int
    scheduled_time: float
    retry_topic: str


class RetryManager:
    def __init__(
        self,
        default_policy: Optional[RetryPolicy] = None,
        publish_fn: Optional[Callable[[str, bytes, Optional[bytes], Dict[str, str]], Awaitable[None]]] = None,
    ):
        self._default_policy = default_policy or RetryPolicy()
        self._topic_policies: Dict[str, RetryPolicy] = {}
        self._publish_fn = publish_fn
        self._circuit_breakers: Dict[str, CircuitBreaker] = {}
        self._pending: List[_PendingRetry] = []
        self._lock = threading.Lock()
        self._running = False
        self._process_task: Optional[asyncio.Task] = None
        self._total_retries: int = 0
        self._total_exhausted: int = 0
        self._per_topic_retries: Dict[str, int] = defaultdict(int)

    def set_policy(self, topic: str, policy: RetryPolicy) -> None:
        self._topic_policies[topic] = policy

    def get_policy(self, topic: str) -> RetryPolicy:
        return self._topic_policies.get(topic, self._default_policy)

    def set_circuit_breaker(self, topic: str, breaker: CircuitBreaker) -> None:
        self._circuit_breakers[topic] = breaker

    def get_circuit_breaker(self, topic: str) -> Optional[CircuitBreaker]:
        return self._circuit_breakers.get(topic)

    async def start(self) -> None:
        self._running = True
        self._process_task = asyncio.ensure_future(self._process_loop())

    async def stop(self) -> None:
        self._running = False
        if self._process_task:
            self._process_task.cancel()
            try:
                await self._process_task
            except asyncio.CancelledError:
                pass

    async def schedule_retry(
        self,
        message_id: str,
        topic: str,
        partition: int,
        offset: int,
        key: Optional[bytes],
        value: bytes,
        attempt: int,
        headers: Optional[Dict[str, str]] = None,
    ) -> bool:
        policy = self.get_policy(topic)

        if attempt >= policy.max_retries:
            self._total_exhausted += 1
            return False

        cb = self._circuit_breakers.get(topic)
        if cb and not cb.allow_request():
            return False

        delay_ms = policy.compute_delay(attempt)
        retry_topic = policy.get_retry_topic(topic, attempt + 1)
        scheduled_time = time.monotonic() + (delay_ms / 1000.0)

        retry_headers = dict(headers) if headers else {}
        retry_headers["x-retry-attempt"] = str(attempt + 1)
        retry_headers["x-retry-original-topic"] = topic
        retry_headers["x-retry-original-partition"] = str(partition)
        retry_headers["x-retry-original-offset"] = str(offset)
        retry_headers["x-retry-scheduled-time"] = str(scheduled_time)
        retry_headers["x-retry-delay-ms"] = str(delay_ms)

        pending = _PendingRetry(
            message_id=message_id,
            topic=topic,
            partition=partition,
            offset=offset,
            key=key,
            value=value,
            headers=retry_headers,
            attempt=attempt + 1,
            scheduled_time=scheduled_time,
            retry_topic=retry_topic,
        )

        with self._lock:
            self._pending.append(pending)
            self._pending.sort(key=lambda p: p.scheduled_time)
            self._total_retries += 1
            self._per_topic_retries[topic] += 1

        return True

    async def _process_loop(self) -> None:
        while self._running:
            await asyncio.sleep(0.1)
            now = time.monotonic()
            to_process = []

            with self._lock:
                while self._pending and self._pending[0].scheduled_time <= now:
                    to_process.append(self._pending.pop(0))

            for entry in to_process:
                await self._execute_retry(entry)

    async def _execute_retry(self, entry: _PendingRetry) -> None:
        if not self._publish_fn:
            return

        cb = self._circuit_breakers.get(entry.topic)

        try:
            await self._publish_fn(entry.retry_topic, entry.value, entry.key, entry.headers)
            if cb:
                cb.record_success()
        except Exception:
            if cb:
                cb.record_failure()

    def pending_count(self, topic: Optional[str] = None) -> int:
        with self._lock:
            if topic:
                return sum(1 for p in self._pending if p.topic == topic)
            return len(self._pending)

    def cancel_pending(self, message_id: str) -> bool:
        with self._lock:
            original_len = len(self._pending)
            self._pending = [p for p in self._pending if p.message_id != message_id]
            return len(self._pending) < original_len

    def cancel_all(self, topic: Optional[str] = None) -> int:
        with self._lock:
            if topic:
                original_len = len(self._pending)
                self._pending = [p for p in self._pending if p.topic != topic]
                return original_len - len(self._pending)
            count = len(self._pending)
            self._pending.clear()
            return count

    def set_publish_fn(self, fn: Callable[[str, bytes, Optional[bytes], Dict[str, str]], Awaitable[None]]) -> None:
        self._publish_fn = fn

    @property
    def metrics(self) -> Dict[str, Any]:
        return {
            "total_retries": self._total_retries,
            "total_exhausted": self._total_exhausted,
            "pending_count": self.pending_count(),
            "per_topic_retries": dict(self._per_topic_retries),
            "circuit_breakers": {
                topic: cb.metrics for topic, cb in self._circuit_breakers.items()
            },
        }
