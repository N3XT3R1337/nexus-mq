import pytest

from nexus_mq.metrics.collector import Counter, Gauge, MetricsCollector
from nexus_mq.metrics.histogram import Histogram
from nexus_mq.metrics.reporter import PrometheusReporter


def test_counter_increment():
    c = Counter("requests_total")
    assert c.value == 0.0
    c.inc()
    assert c.value == 1.0
    c.inc(5.0)
    assert c.value == 6.0
    with pytest.raises(ValueError):
        c.inc(-1)


def test_gauge_set_inc_dec():
    g = Gauge("temperature")
    g.set(25.0)
    assert g.value == 25.0
    g.inc(5.0)
    assert g.value == 30.0
    g.dec(10.0)
    assert g.value == 20.0


def test_histogram_percentiles():
    h = Histogram(name="latency")
    for i in range(1, 101):
        h.record(float(i))

    assert h.count == 100
    p50 = h.p50
    assert 45.0 <= p50 <= 55.0
    p99 = h.p99
    assert p99 >= 95.0


def test_histogram_sliding_window():
    h = Histogram(name="test", window_seconds=60.0, max_samples=1000)
    for v in [10.0, 20.0, 30.0]:
        h.record(v)
    snap = h.snapshot()
    assert snap.count == 3
    assert snap.mean == 20.0
    assert snap.min_value == 10.0
    assert snap.max_value == 30.0


def test_metrics_collector_singleton():
    MetricsCollector.reset_instance()
    c1 = MetricsCollector()
    c2 = MetricsCollector()
    assert c1 is c2
    MetricsCollector.reset_instance()


def test_metrics_collector_register_and_use():
    MetricsCollector.reset_instance()
    mc = MetricsCollector()
    counter = mc.register_counter("test_counter")
    counter.inc(3)
    fetched = mc.get_counter("test_counter")
    assert fetched is not None
    assert fetched.value == 3.0

    gauge = mc.register_gauge("test_gauge")
    gauge.set(42.0)
    fetched_g = mc.get_gauge("test_gauge")
    assert fetched_g is not None
    assert fetched_g.value == 42.0
    MetricsCollector.reset_instance()


def test_prometheus_reporter_format():
    MetricsCollector.reset_instance()
    mc = MetricsCollector()
    c = mc.register_counter("prom_test_counter")
    c.inc(10)
    reporter = PrometheusReporter(mc)
    output = reporter.format_metrics()
    assert "prom_test_counter" in output
    assert "# TYPE prom_test_counter counter" in output
    assert "10" in output
    MetricsCollector.reset_instance()


def test_histogram_snapshot_stddev():
    h = Histogram(name="std")
    h.record(10.0)
    h.record(10.0)
    h.record(10.0)
    snap = h.snapshot()
    assert snap.stddev == 0.0


def test_counter_reset():
    c = Counter("resets")
    c.inc(7)
    val = c.reset()
    assert val == 7.0
    assert c.value == 0.0


def test_histogram_empty():
    h = Histogram(name="empty")
    assert h.count == 0
    assert h.mean == 0.0
    assert h.p50 == 0.0
    snap = h.snapshot()
    assert snap.count == 0
