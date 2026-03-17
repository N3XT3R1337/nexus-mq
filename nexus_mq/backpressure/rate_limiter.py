import asyncio
import time
import threading
import math
from dataclasses import dataclass, field
from typing import Dict, Optional
from collections import deque


@dataclass
class RateLimiterConfig:
    rate_per_second: float = 1000.0
    burst_size: int = 100
    per_client: bool = False
    per_topic: bool = False


class TokenBucketRateLimiter:
    def __init__(self, rate_per_second: float = 1000.0, burst_size: Optional[int] = None):
        self._rate = rate_per_second
        self._burst = burst_size if burst_size is not None else int(rate_per_second)
        self._tokens: float = float(self._burst)
        self._last_refill = time.monotonic()
        self._lock = threading.Lock()
        self._total_acquired: int = 0
        self._total_rejected: int = 0
        self._total_waited: float = 0.0
        self._client_buckets: Dict[str, "_ClientBucket"] = {}
        self._topic_buckets: Dict[str, "_ClientBucket"] = {}

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(float(self._burst), self._tokens + elapsed * self._rate)
        self._last_refill = now

    async def acquire(self, permits: int = 1, timeout: Optional[float] = None, client_id: Optional[str] = None, topic: Optional[str] = None) -> bool:
        if client_id:
            return await self._acquire_scoped(self._client_buckets, client_id, permits, timeout)
        if topic:
            return await self._acquire_scoped(self._topic_buckets, topic, permits, timeout)
        return await self._acquire_global(permits, timeout)

    async def _acquire_global(self, permits: int, timeout: Optional[float]) -> bool:
        deadline = time.monotonic() + timeout if timeout else None
        while True:
            with self._lock:
                self._refill()
                if self._tokens >= permits:
                    self._tokens -= permits
                    self._total_acquired += permits
                    return True
                wait_time = (permits - self._tokens) / self._rate if self._rate > 0 else float("inf")
            if deadline:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._total_rejected += permits
                    return False
                wait_time = min(wait_time, remaining)
            start = time.monotonic()
            await asyncio.sleep(min(wait_time, 0.1))
            self._total_waited += time.monotonic() - start

    async def _acquire_scoped(self, buckets: Dict[str, "_ClientBucket"], key: str, permits: int, timeout: Optional[float]) -> bool:
        bucket = self._get_or_create_bucket(buckets, key)
        deadline = time.monotonic() + timeout if timeout else None
        while True:
            with self._lock:
                bucket.refill(self._rate, self._burst)
                if bucket.tokens >= permits:
                    bucket.tokens -= permits
                    self._total_acquired += permits
                    return True
                wait_time = (permits - bucket.tokens) / self._rate if self._rate > 0 else float("inf")
            if deadline:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._total_rejected += permits
                    return False
                wait_time = min(wait_time, remaining)
            await asyncio.sleep(min(wait_time, 0.1))

    def _get_or_create_bucket(self, buckets: Dict[str, "_ClientBucket"], key: str) -> "_ClientBucket":
        if key not in buckets:
            buckets[key] = _ClientBucket(tokens=float(self._burst), last_refill=time.monotonic())
        return buckets[key]

    def try_acquire(self, permits: int = 1) -> bool:
        with self._lock:
            self._refill()
            if self._tokens >= permits:
                self._tokens -= permits
                self._total_acquired += permits
                return True
            self._total_rejected += permits
            return False

    @property
    def available_tokens(self) -> float:
        with self._lock:
            self._refill()
            return self._tokens

    @property
    def metrics(self) -> Dict[str, float]:
        return {
            "total_acquired": self._total_acquired,
            "total_rejected": self._total_rejected,
            "total_waited_seconds": self._total_waited,
            "available_tokens": self.available_tokens,
            "rate_per_second": self._rate,
            "burst_size": self._burst,
        }

    def update_rate(self, rate_per_second: float, burst_size: Optional[int] = None) -> None:
        with self._lock:
            self._rate = rate_per_second
            if burst_size is not None:
                self._burst = burst_size
            self._refill()


class _ClientBucket:
    __slots__ = ("tokens", "last_refill")

    def __init__(self, tokens: float, last_refill: float):
        self.tokens = tokens
        self.last_refill = last_refill

    def refill(self, rate: float, burst: int) -> None:
        now = time.monotonic()
        elapsed = now - self.last_refill
        self.tokens = min(float(burst), self.tokens + elapsed * rate)
        self.last_refill = now


class SlidingWindowRateLimiter:
    def __init__(self, rate_per_second: float = 1000.0, window_seconds: float = 1.0):
        self._rate = rate_per_second
        self._window = window_seconds
        self._max_requests = int(rate_per_second * window_seconds)
        self._timestamps: deque = deque()
        self._lock = threading.Lock()
        self._client_windows: Dict[str, deque] = {}
        self._topic_windows: Dict[str, deque] = {}
        self._total_acquired: int = 0
        self._total_rejected: int = 0

    def _cleanup(self, window: deque) -> None:
        cutoff = time.monotonic() - self._window
        while window and window[0] < cutoff:
            window.popleft()

    async def acquire(self, permits: int = 1, timeout: Optional[float] = None, client_id: Optional[str] = None, topic: Optional[str] = None) -> bool:
        if client_id:
            return await self._acquire_scoped(self._client_windows, client_id, permits, timeout)
        if topic:
            return await self._acquire_scoped(self._topic_windows, topic, permits, timeout)
        return await self._acquire_global(permits, timeout)

    async def _acquire_global(self, permits: int, timeout: Optional[float]) -> bool:
        deadline = time.monotonic() + timeout if timeout else None
        while True:
            with self._lock:
                self._cleanup(self._timestamps)
                if len(self._timestamps) + permits <= self._max_requests:
                    now = time.monotonic()
                    for _ in range(permits):
                        self._timestamps.append(now)
                    self._total_acquired += permits
                    return True
            if deadline and time.monotonic() >= deadline:
                self._total_rejected += permits
                return False
            await asyncio.sleep(0.01)

    async def _acquire_scoped(self, windows: Dict[str, deque], key: str, permits: int, timeout: Optional[float]) -> bool:
        if key not in windows:
            windows[key] = deque()
        window = windows[key]
        deadline = time.monotonic() + timeout if timeout else None
        while True:
            with self._lock:
                self._cleanup(window)
                if len(window) + permits <= self._max_requests:
                    now = time.monotonic()
                    for _ in range(permits):
                        window.append(now)
                    self._total_acquired += permits
                    return True
            if deadline and time.monotonic() >= deadline:
                self._total_rejected += permits
                return False
            await asyncio.sleep(0.01)

    def try_acquire(self, permits: int = 1) -> bool:
        with self._lock:
            self._cleanup(self._timestamps)
            if len(self._timestamps) + permits <= self._max_requests:
                now = time.monotonic()
                for _ in range(permits):
                    self._timestamps.append(now)
                self._total_acquired += permits
                return True
            self._total_rejected += permits
            return False

    @property
    def current_count(self) -> int:
        with self._lock:
            self._cleanup(self._timestamps)
            return len(self._timestamps)

    @property
    def metrics(self) -> Dict[str, float]:
        return {
            "total_acquired": self._total_acquired,
            "total_rejected": self._total_rejected,
            "current_window_count": self.current_count,
            "max_requests": self._max_requests,
            "rate_per_second": self._rate,
        }


class AdaptiveRateLimiter:
    def __init__(
        self,
        initial_rate: float = 1000.0,
        min_rate: float = 10.0,
        max_rate: float = 100000.0,
        increase_factor: float = 1.1,
        decrease_factor: float = 0.5,
        target_latency_ms: float = 100.0,
        adjustment_interval: float = 5.0,
    ):
        self._current_rate = initial_rate
        self._min_rate = min_rate
        self._max_rate = max_rate
        self._increase_factor = increase_factor
        self._decrease_factor = decrease_factor
        self._target_latency_ms = target_latency_ms
        self._adjustment_interval = adjustment_interval
        self._bucket = TokenBucketRateLimiter(rate_per_second=initial_rate, burst_size=int(initial_rate))
        self._latency_samples: deque = deque(maxlen=1000)
        self._lock = threading.Lock()
        self._last_adjustment = time.monotonic()
        self._running = False
        self._adjust_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        self._running = True
        self._adjust_task = asyncio.ensure_future(self._adjustment_loop())

    async def stop(self) -> None:
        self._running = False
        if self._adjust_task:
            self._adjust_task.cancel()
            try:
                await self._adjust_task
            except asyncio.CancelledError:
                pass

    def record_latency(self, latency_ms: float) -> None:
        with self._lock:
            self._latency_samples.append((time.monotonic(), latency_ms))

    async def acquire(self, permits: int = 1, timeout: Optional[float] = None) -> bool:
        return await self._bucket.acquire(permits=permits, timeout=timeout)

    def try_acquire(self, permits: int = 1) -> bool:
        return self._bucket.try_acquire(permits)

    def _compute_avg_latency(self) -> Optional[float]:
        with self._lock:
            cutoff = time.monotonic() - self._adjustment_interval
            recent = [lat for ts, lat in self._latency_samples if ts >= cutoff]
            if not recent:
                return None
            return sum(recent) / len(recent)

    def _adjust_rate(self) -> None:
        avg_latency = self._compute_avg_latency()
        if avg_latency is None:
            return
        if avg_latency > self._target_latency_ms:
            ratio = self._target_latency_ms / avg_latency
            factor = max(self._decrease_factor, ratio)
            new_rate = max(self._min_rate, self._current_rate * factor)
        else:
            new_rate = min(self._max_rate, self._current_rate * self._increase_factor)
        self._current_rate = new_rate
        self._bucket.update_rate(new_rate, burst_size=int(new_rate))

    async def _adjustment_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self._adjustment_interval)
            self._adjust_rate()
            self._last_adjustment = time.monotonic()

    @property
    def current_rate(self) -> float:
        return self._current_rate

    @property
    def metrics(self) -> Dict[str, float]:
        base = self._bucket.metrics
        base["current_adaptive_rate"] = self._current_rate
        base["min_rate"] = self._min_rate
        base["max_rate"] = self._max_rate
        base["target_latency_ms"] = self._target_latency_ms
        avg = self._compute_avg_latency()
        base["avg_latency_ms"] = avg if avg is not None else 0.0
        return base
