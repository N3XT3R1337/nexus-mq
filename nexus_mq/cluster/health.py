from __future__ import annotations

import asyncio
import math
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any, Optional, List, Dict, Callable, Awaitable, Deque


class HealthStatus(Enum):
    HEALTHY = auto()
    DEGRADED = auto()
    UNHEALTHY = auto()
    UNKNOWN = auto()


@dataclass
class PingResult:
    target_id: str
    success: bool
    latency_ms: float = 0.0
    timestamp: float = 0.0
    error: Optional[str] = None


@dataclass
class NodeHealthInfo:
    node_id: str
    status: HealthStatus = HealthStatus.UNKNOWN
    phi: float = 0.0
    avg_latency_ms: float = 0.0
    last_ping_time: float = 0.0
    consecutive_failures: int = 0
    total_pings: int = 0
    total_failures: int = 0
    is_live: bool = False
    is_ready: bool = False


class PhiAccrualDetector:
    def __init__(
        self,
        threshold: float = 8.0,
        max_sample_size: int = 200,
        min_std_dev_ms: float = 100.0,
        initial_heartbeat_ms: float = 1000.0,
    ):
        self._threshold = threshold
        self._max_sample_size = max_sample_size
        self._min_std_dev = min_std_dev_ms
        self._intervals: Deque[float] = deque(maxlen=max_sample_size)
        self._last_heartbeat: float = 0.0
        self._initial_interval = initial_heartbeat_ms

    def heartbeat(self, timestamp: Optional[float] = None) -> None:
        ts = timestamp or (time.monotonic() * 1000.0)
        if self._last_heartbeat > 0:
            interval = ts - self._last_heartbeat
            self._intervals.append(interval)
        self._last_heartbeat = ts

    def phi(self, now: Optional[float] = None) -> float:
        ts = now or (time.monotonic() * 1000.0)
        if self._last_heartbeat == 0:
            return 0.0

        elapsed = ts - self._last_heartbeat

        if len(self._intervals) == 0:
            mean = self._initial_interval
            std_dev = mean / 4.0
        else:
            mean = sum(self._intervals) / len(self._intervals)
            variance = sum((x - mean) ** 2 for x in self._intervals) / len(self._intervals)
            std_dev = math.sqrt(variance)

        std_dev = max(std_dev, self._min_std_dev)

        y = (elapsed - mean) / std_dev
        e = math.exp(-y * (math.pi / math.sqrt(6.0)))
        p = 1.0 / (1.0 + e)

        if p == 0:
            return 0.0
        if p >= 1.0:
            return float("inf")

        return -math.log10(1.0 - p)

    def is_available(self, now: Optional[float] = None) -> bool:
        return self.phi(now) < self._threshold

    @property
    def threshold(self) -> float:
        return self._threshold

    @property
    def sample_count(self) -> int:
        return len(self._intervals)

    def mean_interval(self) -> float:
        if not self._intervals:
            return self._initial_interval
        return sum(self._intervals) / len(self._intervals)


class HealthChecker:
    def __init__(
        self,
        local_node_id: str,
        ping_interval_s: float = 1.0,
        phi_threshold: float = 8.0,
        degraded_threshold: float = 5.0,
        history_size: int = 100,
        ping_fn: Optional[Callable[[str], Awaitable[PingResult]]] = None,
    ):
        self._local_node_id = local_node_id
        self._ping_interval = ping_interval_s
        self._phi_threshold = phi_threshold
        self._degraded_threshold = degraded_threshold
        self._history_size = history_size
        self._ping_fn = ping_fn
        self._detectors: Dict[str, PhiAccrualDetector] = {}
        self._health_info: Dict[str, NodeHealthInfo] = {}
        self._ping_history: Dict[str, Deque[PingResult]] = {}
        self._check_task: Optional[asyncio.Task] = None
        self._running = False
        self._liveness_checks: Dict[str, Callable[[], Awaitable[bool]]] = {}
        self._readiness_checks: Dict[str, Callable[[], Awaitable[bool]]] = {}

    async def start(self) -> None:
        self._running = True
        loop = asyncio.get_event_loop()
        self._check_task = loop.create_task(self._check_loop())

    async def stop(self) -> None:
        self._running = False
        if self._check_task and not self._check_task.done():
            self._check_task.cancel()
            try:
                await self._check_task
            except asyncio.CancelledError:
                pass

    def add_node(self, node_id: str) -> None:
        if node_id == self._local_node_id:
            return
        if node_id not in self._detectors:
            self._detectors[node_id] = PhiAccrualDetector(
                threshold=self._phi_threshold,
            )
            self._health_info[node_id] = NodeHealthInfo(node_id=node_id)
            self._ping_history[node_id] = deque(maxlen=self._history_size)

    def remove_node(self, node_id: str) -> None:
        self._detectors.pop(node_id, None)
        self._health_info.pop(node_id, None)
        self._ping_history.pop(node_id, None)

    def register_liveness_check(self, name: str, check: Callable[[], Awaitable[bool]]) -> None:
        self._liveness_checks[name] = check

    def register_readiness_check(self, name: str, check: Callable[[], Awaitable[bool]]) -> None:
        self._readiness_checks[name] = check

    async def _check_loop(self) -> None:
        while self._running:
            try:
                tasks = []
                for node_id in list(self._detectors.keys()):
                    tasks.append(self._ping_node(node_id))
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
                self._update_health_statuses()
                await asyncio.sleep(self._ping_interval)
            except asyncio.CancelledError:
                break
            except Exception:
                pass

    async def _ping_node(self, node_id: str) -> None:
        if self._ping_fn is None:
            return

        start_time = time.monotonic()
        try:
            result = await asyncio.wait_for(
                self._ping_fn(node_id),
                timeout=self._ping_interval * 2,
            )
        except asyncio.TimeoutError:
            result = PingResult(
                target_id=node_id,
                success=False,
                timestamp=time.time(),
                error="timeout",
            )
        except Exception as e:
            result = PingResult(
                target_id=node_id,
                success=False,
                timestamp=time.time(),
                error=str(e),
            )

        elapsed_ms = (time.monotonic() - start_time) * 1000.0
        result.latency_ms = elapsed_ms
        result.timestamp = result.timestamp or time.time()

        if node_id in self._ping_history:
            self._ping_history[node_id].append(result)

        info = self._health_info.get(node_id)
        if info:
            info.total_pings += 1
            info.last_ping_time = result.timestamp

        if result.success:
            detector = self._detectors.get(node_id)
            if detector:
                detector.heartbeat(time.monotonic() * 1000.0)
            if info:
                info.consecutive_failures = 0
                info.avg_latency_ms = self._compute_avg_latency(node_id)
        else:
            if info:
                info.consecutive_failures += 1
                info.total_failures += 1

    def _compute_avg_latency(self, node_id: str) -> float:
        history = self._ping_history.get(node_id)
        if not history:
            return 0.0
        successful = [r.latency_ms for r in history if r.success]
        if not successful:
            return 0.0
        return sum(successful) / len(successful)

    def _update_health_statuses(self) -> None:
        now_ms = time.monotonic() * 1000.0
        for node_id, detector in self._detectors.items():
            info = self._health_info.get(node_id)
            if not info:
                continue

            phi_value = detector.phi(now_ms)
            info.phi = phi_value

            if phi_value >= self._phi_threshold:
                info.status = HealthStatus.UNHEALTHY
                info.is_live = False
                info.is_ready = False
            elif phi_value >= self._degraded_threshold:
                info.status = HealthStatus.DEGRADED
                info.is_live = True
                info.is_ready = False
            elif detector.sample_count > 0:
                info.status = HealthStatus.HEALTHY
                info.is_live = True
                info.is_ready = True
            else:
                info.status = HealthStatus.UNKNOWN
                info.is_live = False
                info.is_ready = False

    def record_heartbeat(self, node_id: str) -> None:
        detector = self._detectors.get(node_id)
        if detector:
            detector.heartbeat(time.monotonic() * 1000.0)
            info = self._health_info.get(node_id)
            if info:
                info.consecutive_failures = 0
                info.last_ping_time = time.time()

    def get_health(self, node_id: str) -> Optional[NodeHealthInfo]:
        self._update_health_statuses()
        return self._health_info.get(node_id)

    def get_all_health(self) -> Dict[str, NodeHealthInfo]:
        self._update_health_statuses()
        return dict(self._health_info)

    def get_healthy_nodes(self) -> List[str]:
        self._update_health_statuses()
        return [
            nid for nid, info in self._health_info.items()
            if info.status in (HealthStatus.HEALTHY, HealthStatus.DEGRADED)
        ]

    def get_unhealthy_nodes(self) -> List[str]:
        self._update_health_statuses()
        return [
            nid for nid, info in self._health_info.items()
            if info.status == HealthStatus.UNHEALTHY
        ]

    def is_node_healthy(self, node_id: str) -> bool:
        info = self.get_health(node_id)
        return info is not None and info.status == HealthStatus.HEALTHY

    def get_phi(self, node_id: str) -> float:
        detector = self._detectors.get(node_id)
        if detector is None:
            return float("inf")
        return detector.phi(time.monotonic() * 1000.0)

    def get_ping_history(self, node_id: str, limit: int = 10) -> List[PingResult]:
        history = self._ping_history.get(node_id)
        if not history:
            return []
        return list(history)[-limit:]

    async def check_liveness(self) -> Dict[str, bool]:
        results: Dict[str, bool] = {}
        for name, check in self._liveness_checks.items():
            try:
                results[name] = await asyncio.wait_for(check(), timeout=5.0)
            except Exception:
                results[name] = False
        return results

    async def check_readiness(self) -> Dict[str, bool]:
        results: Dict[str, bool] = {}
        for name, check in self._readiness_checks.items():
            try:
                results[name] = await asyncio.wait_for(check(), timeout=5.0)
            except Exception:
                results[name] = False
        return results

    async def is_live(self) -> bool:
        results = await self.check_liveness()
        return all(results.values()) if results else True

    async def is_ready(self) -> bool:
        results = await self.check_readiness()
        return all(results.values()) if results else True

    def aggregate_status(self) -> HealthStatus:
        self._update_health_statuses()
        if not self._health_info:
            return HealthStatus.HEALTHY

        statuses = [info.status for info in self._health_info.values()]
        unhealthy = sum(1 for s in statuses if s == HealthStatus.UNHEALTHY)
        degraded = sum(1 for s in statuses if s == HealthStatus.DEGRADED)
        total = len(statuses)

        if total == 0:
            return HealthStatus.HEALTHY
        if unhealthy > total // 2:
            return HealthStatus.UNHEALTHY
        if unhealthy > 0 or degraded > 0:
            return HealthStatus.DEGRADED
        return HealthStatus.HEALTHY

    def to_dict(self) -> Dict[str, Any]:
        self._update_health_statuses()
        return {
            "local_node_id": self._local_node_id,
            "aggregate_status": self.aggregate_status().name,
            "nodes": {
                nid: {
                    "status": info.status.name,
                    "phi": round(info.phi, 3),
                    "avg_latency_ms": round(info.avg_latency_ms, 2),
                    "consecutive_failures": info.consecutive_failures,
                    "total_pings": info.total_pings,
                    "total_failures": info.total_failures,
                    "is_live": info.is_live,
                    "is_ready": info.is_ready,
                }
                for nid, info in self._health_info.items()
            },
        }
