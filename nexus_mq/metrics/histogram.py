import math
import time
import threading
from dataclasses import dataclass, field
from typing import List, Optional, Dict, Tuple
from collections import deque


@dataclass
class HistogramSnapshot:
    count: int
    total: float
    min_value: float
    max_value: float
    mean: float
    stddev: float
    p50: float
    p75: float
    p90: float
    p95: float
    p99: float
    p999: float
    buckets: Dict[float, int]
    timestamp: float = field(default_factory=time.time)


class Histogram:
    _DEFAULT_BUCKETS = [
        0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 75.0,
        100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0, 5000.0, 10000.0,
    ]

    def __init__(
        self,
        name: str = "",
        buckets: Optional[List[float]] = None,
        window_seconds: float = 60.0,
        max_samples: int = 10000,
    ):
        self._name = name
        self._bucket_bounds = sorted(buckets) if buckets else list(self._DEFAULT_BUCKETS)
        self._window_seconds = window_seconds
        self._max_samples = max_samples
        self._samples: deque = deque(maxlen=max_samples)
        self._bucket_counts: Dict[float, int] = {b: 0 for b in self._bucket_bounds}
        self._bucket_counts[float("inf")] = 0
        self._count: int = 0
        self._total: float = 0.0
        self._min: float = float("inf")
        self._max: float = float("-inf")
        self._sum_squares: float = 0.0
        self._lock = threading.Lock()

    @property
    def name(self) -> str:
        return self._name

    def record(self, value: float) -> None:
        with self._lock:
            now = time.monotonic()
            self._samples.append((now, value))
            self._count += 1
            self._total += value
            self._sum_squares += value * value
            self._min = min(self._min, value)
            self._max = max(self._max, value)

            placed = False
            for bound in self._bucket_bounds:
                if value <= bound:
                    self._bucket_counts[bound] += 1
                    placed = True
                    break
            if not placed:
                self._bucket_counts[float("inf")] += 1

    def _get_window_samples(self) -> List[float]:
        cutoff = time.monotonic() - self._window_seconds
        return [v for t, v in self._samples if t >= cutoff]

    def _percentile(self, sorted_values: List[float], p: float) -> float:
        if not sorted_values:
            return 0.0
        n = len(sorted_values)
        if n == 1:
            return sorted_values[0]
        rank = (p / 100.0) * (n - 1)
        lower = int(math.floor(rank))
        upper = int(math.ceil(rank))
        if lower == upper:
            return sorted_values[lower]
        fraction = rank - lower
        return sorted_values[lower] + fraction * (sorted_values[upper] - sorted_values[lower])

    @property
    def count(self) -> int:
        with self._lock:
            return self._count

    @property
    def total(self) -> float:
        with self._lock:
            return self._total

    @property
    def min_value(self) -> float:
        with self._lock:
            return self._min if self._count > 0 else 0.0

    @property
    def max_value(self) -> float:
        with self._lock:
            return self._max if self._count > 0 else 0.0

    @property
    def mean(self) -> float:
        with self._lock:
            if self._count == 0:
                return 0.0
            return self._total / self._count

    @property
    def stddev(self) -> float:
        with self._lock:
            if self._count < 2:
                return 0.0
            mean = self._total / self._count
            variance = (self._sum_squares / self._count) - (mean * mean)
            return math.sqrt(max(0.0, variance))

    def percentile(self, p: float) -> float:
        with self._lock:
            values = self._get_window_samples()
            if not values:
                return 0.0
            values.sort()
            return self._percentile(values, p)

    @property
    def p50(self) -> float:
        return self.percentile(50.0)

    @property
    def p75(self) -> float:
        return self.percentile(75.0)

    @property
    def p90(self) -> float:
        return self.percentile(90.0)

    @property
    def p95(self) -> float:
        return self.percentile(95.0)

    @property
    def p99(self) -> float:
        return self.percentile(99.0)

    @property
    def p999(self) -> float:
        return self.percentile(99.9)

    def snapshot(self) -> HistogramSnapshot:
        with self._lock:
            values = self._get_window_samples()
            values.sort()

            count = len(values)
            total = sum(values) if values else 0.0
            min_val = values[0] if values else 0.0
            max_val = values[-1] if values else 0.0
            mean_val = total / count if count > 0 else 0.0

            if count >= 2:
                ss = sum((v - mean_val) ** 2 for v in values)
                stddev_val = math.sqrt(ss / count)
            else:
                stddev_val = 0.0

            return HistogramSnapshot(
                count=count,
                total=total,
                min_value=min_val,
                max_value=max_val,
                mean=mean_val,
                stddev=stddev_val,
                p50=self._percentile(values, 50.0),
                p75=self._percentile(values, 75.0),
                p90=self._percentile(values, 90.0),
                p95=self._percentile(values, 95.0),
                p99=self._percentile(values, 99.0),
                p999=self._percentile(values, 99.9),
                buckets=dict(self._bucket_counts),
            )

    def windowed_rate(self) -> float:
        with self._lock:
            values = self._get_window_samples()
            if not values:
                return 0.0
            return len(values) / self._window_seconds

    def merge(self, other: "Histogram") -> "Histogram":
        merged = Histogram(
            name=f"{self._name}+{other._name}",
            buckets=sorted(set(self._bucket_bounds + other._bucket_bounds)),
            window_seconds=max(self._window_seconds, other._window_seconds),
            max_samples=max(self._max_samples, other._max_samples),
        )
        with self._lock:
            for ts, val in self._samples:
                merged._samples.append((ts, val))
                merged._count += 1
                merged._total += val
                merged._sum_squares += val * val
        with other._lock:
            for ts, val in other._samples:
                merged._samples.append((ts, val))
                merged._count += 1
                merged._total += val
                merged._sum_squares += val * val
        if merged._count > 0:
            all_vals = [v for _, v in merged._samples]
            merged._min = min(all_vals)
            merged._max = max(all_vals)
            for val in all_vals:
                placed = False
                for bound in merged._bucket_bounds:
                    if val <= bound:
                        merged._bucket_counts[bound] = merged._bucket_counts.get(bound, 0) + 1
                        placed = True
                        break
                if not placed:
                    merged._bucket_counts[float("inf")] = merged._bucket_counts.get(float("inf"), 0) + 1
        return merged

    def reset(self) -> HistogramSnapshot:
        with self._lock:
            snap = self.snapshot()
            self._samples.clear()
            self._count = 0
            self._total = 0.0
            self._min = float("inf")
            self._max = float("-inf")
            self._sum_squares = 0.0
            self._bucket_counts = {b: 0 for b in self._bucket_bounds}
            self._bucket_counts[float("inf")] = 0
            return snap

    def rate_per_second(self, window: Optional[float] = None) -> float:
        with self._lock:
            w = window if window else self._window_seconds
            cutoff = time.monotonic() - w
            count = sum(1 for t, _ in self._samples if t >= cutoff)
            return count / w if w > 0 else 0.0

    def to_dict(self) -> Dict:
        snap = self.snapshot()
        return {
            "name": self._name,
            "count": snap.count,
            "total": snap.total,
            "min": snap.min_value,
            "max": snap.max_value,
            "mean": snap.mean,
            "stddev": snap.stddev,
            "p50": snap.p50,
            "p75": snap.p75,
            "p90": snap.p90,
            "p95": snap.p95,
            "p99": snap.p99,
            "p999": snap.p999,
            "rate": self.windowed_rate(),
        }
