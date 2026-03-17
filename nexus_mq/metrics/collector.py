import time
import threading
from typing import Dict, Optional, Any, Tuple
from collections import defaultdict
from nexus_mq.metrics.histogram import Histogram


class Counter:
    def __init__(self, name: str, labels: Optional[Dict[str, str]] = None):
        self._name = name
        self._labels = labels or {}
        self._value: float = 0.0
        self._lock = threading.Lock()

    @property
    def name(self) -> str:
        return self._name

    @property
    def labels(self) -> Dict[str, str]:
        return dict(self._labels)

    @property
    def value(self) -> float:
        with self._lock:
            return self._value

    def inc(self, amount: float = 1.0) -> None:
        if amount < 0:
            raise ValueError("Counter can only be incremented")
        with self._lock:
            self._value += amount

    def reset(self) -> float:
        with self._lock:
            val = self._value
            self._value = 0.0
            return val

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self._name,
            "type": "counter",
            "value": self.value,
            "labels": self._labels,
        }


class Gauge:
    def __init__(self, name: str, labels: Optional[Dict[str, str]] = None):
        self._name = name
        self._labels = labels or {}
        self._value: float = 0.0
        self._lock = threading.Lock()

    @property
    def name(self) -> str:
        return self._name

    @property
    def labels(self) -> Dict[str, str]:
        return dict(self._labels)

    @property
    def value(self) -> float:
        with self._lock:
            return self._value

    def set(self, value: float) -> None:
        with self._lock:
            self._value = value

    def inc(self, amount: float = 1.0) -> None:
        with self._lock:
            self._value += amount

    def dec(self, amount: float = 1.0) -> None:
        with self._lock:
            self._value -= amount

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self._name,
            "type": "gauge",
            "value": self.value,
            "labels": self._labels,
        }


class MetricsCollector:
    _instance: Optional["MetricsCollector"] = None
    _init_lock = threading.Lock()

    def __new__(cls, *args: Any, **kwargs: Any) -> "MetricsCollector":
        if cls._instance is None:
            with cls._init_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self, rate_interval: float = 5.0):
        if self._initialized:
            return
        self._initialized = True
        self._lock = threading.Lock()
        self._counters: Dict[str, Counter] = {}
        self._gauges: Dict[str, Gauge] = {}
        self._histograms: Dict[str, Histogram] = {}
        self._labeled_gauges: Dict[Tuple, Gauge] = {}
        self._rate_interval = rate_interval
        self._rate_task_running = False
        self._last_rate_values: Dict[str, float] = {}
        self._last_rate_time: float = time.monotonic()

        self._register_builtins()

    def _register_builtins(self) -> None:
        self.register_counter("messages_produced_total")
        self.register_counter("messages_consumed_total")
        self.register_gauge("messages_in_per_sec")
        self.register_gauge("messages_out_per_sec")
        self.register_histogram("produce_latency_ms")
        self.register_histogram("fetch_latency_ms")
        self.register_gauge("partition_count")
        self.register_gauge("active_connections")
        self.register_gauge("replication_lag")
        self.register_counter("dlq_messages_total")
        self.register_gauge("bytes_in_per_sec")
        self.register_gauge("bytes_out_per_sec")

    @classmethod
    def reset_instance(cls) -> None:
        with cls._init_lock:
            cls._instance = None

    def register_counter(self, name: str, labels: Optional[Dict[str, str]] = None) -> Counter:
        with self._lock:
            key = name
            if key not in self._counters:
                self._counters[key] = Counter(name, labels)
            return self._counters[key]

    def register_gauge(self, name: str, labels: Optional[Dict[str, str]] = None) -> Gauge:
        with self._lock:
            key = name
            if key not in self._gauges:
                self._gauges[key] = Gauge(name, labels)
            return self._gauges[key]

    def register_histogram(self, name: str, buckets: Optional[list] = None) -> Histogram:
        with self._lock:
            if name not in self._histograms:
                self._histograms[name] = Histogram(name=name, buckets=buckets)
            return self._histograms[name]

    def get_counter(self, name: str) -> Optional[Counter]:
        return self._counters.get(name)

    def get_gauge(self, name: str) -> Optional[Gauge]:
        return self._gauges.get(name)

    def get_histogram(self, name: str) -> Optional[Histogram]:
        return self._histograms.get(name)

    def get_or_create_labeled_gauge(self, name: str, **labels: str) -> Gauge:
        key = (name,) + tuple(sorted(labels.items()))
        with self._lock:
            if key not in self._labeled_gauges:
                self._labeled_gauges[key] = Gauge(name, labels)
            return self._labeled_gauges[key]

    def consumer_lag(self, group: str, topic: str, partition: int) -> Gauge:
        return self.get_or_create_labeled_gauge(
            "consumer_lag", group=group, topic=topic, partition=str(partition)
        )

    def inc_counter(self, name: str, amount: float = 1.0) -> None:
        counter = self._counters.get(name)
        if counter:
            counter.inc(amount)

    def set_gauge(self, name: str, value: float) -> None:
        gauge = self._gauges.get(name)
        if gauge:
            gauge.set(value)

    def record_histogram(self, name: str, value: float) -> None:
        hist = self._histograms.get(name)
        if hist:
            hist.record(value)

    def record_produce(self, latency_ms: Optional[float] = None, bytes_count: int = 0) -> None:
        self.inc_counter("messages_produced_total")
        if latency_ms is not None:
            self.record_histogram("produce_latency_ms", latency_ms)

    def record_consume(self, latency_ms: Optional[float] = None, bytes_count: int = 0) -> None:
        self.inc_counter("messages_consumed_total")
        if latency_ms is not None:
            self.record_histogram("fetch_latency_ms", latency_ms)

    def compute_rates(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_rate_time
        if elapsed <= 0:
            return

        produced = self._counters.get("messages_produced_total")
        consumed = self._counters.get("messages_consumed_total")

        if produced:
            current = produced.value
            prev = self._last_rate_values.get("messages_produced_total", 0.0)
            rate = (current - prev) / elapsed
            self.set_gauge("messages_in_per_sec", rate)
            self._last_rate_values["messages_produced_total"] = current

        if consumed:
            current = consumed.value
            prev = self._last_rate_values.get("messages_consumed_total", 0.0)
            rate = (current - prev) / elapsed
            self.set_gauge("messages_out_per_sec", rate)
            self._last_rate_values["messages_consumed_total"] = current

        self._last_rate_time = now

    def get_all_metrics(self) -> Dict[str, Any]:
        self.compute_rates()
        result: Dict[str, Any] = {"counters": {}, "gauges": {}, "histograms": {}}

        for name, counter in self._counters.items():
            result["counters"][name] = counter.to_dict()

        for name, gauge in self._gauges.items():
            result["gauges"][name] = gauge.to_dict()

        for key, gauge in self._labeled_gauges.items():
            label_name = f"{gauge.name}{{{','.join(f'{k}={v}' for k, v in gauge.labels.items())}}}"
            result["gauges"][label_name] = gauge.to_dict()

        for name, hist in self._histograms.items():
            result["histograms"][name] = hist.to_dict()

        return result

    def get_flat_metrics(self) -> Dict[str, float]:
        self.compute_rates()
        result: Dict[str, float] = {}

        for name, counter in self._counters.items():
            result[name] = counter.value

        for name, gauge in self._gauges.items():
            result[name] = gauge.value

        for key, gauge in self._labeled_gauges.items():
            label_str = ",".join(f"{k}={v}" for k, v in gauge.labels.items())
            result[f"{gauge.name}{{{label_str}}}"] = gauge.value

        for name, hist in self._histograms.items():
            snap = hist.snapshot()
            result[f"{name}_count"] = snap.count
            result[f"{name}_mean"] = snap.mean
            result[f"{name}_p50"] = snap.p50
            result[f"{name}_p95"] = snap.p95
            result[f"{name}_p99"] = snap.p99
            result[f"{name}_max"] = snap.max_value

        return result

    def reset_all(self) -> None:
        with self._lock:
            self._counters.clear()
            self._gauges.clear()
            self._histograms.clear()
            self._labeled_gauges.clear()
            self._last_rate_values.clear()
            self._last_rate_time = time.monotonic()
            self._register_builtins()
