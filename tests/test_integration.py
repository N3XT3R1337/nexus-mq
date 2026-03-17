import asyncio
import os
import time
import pytest

from nexus_mq.storage.segment import Segment, Record
from nexus_mq.storage.commit_log import CommitLog
from nexus_mq.producer.batcher import RecordBatcher, ProducerRecord, ProducerBatch
from nexus_mq.producer.compressor import Compressor, CompressionType
from nexus_mq.consumer.group import ConsumerGroup, GroupState
from nexus_mq.consumer.rebalance import (
    CooperativeRebalancer,
    AssignmentStrategy,
    MemberSubscription,
)
from nexus_mq.dlq.dead_letter import DeadLetterQueue, DLQConfig
from nexus_mq.dlq.retry import RetryPolicy, RetryStrategy, RetryManager
from nexus_mq.metrics.collector import MetricsCollector, Counter
from nexus_mq.metrics.histogram import Histogram


def test_segment_write_read(tmp_path):
    seg_dir = str(tmp_path / "seg")
    seg = Segment(base_path=seg_dir, base_offset=0, max_size=1048576)
    off0 = seg.append(key=b"k1", value=b"v1")
    off1 = seg.append(key=b"k2", value=b"v2")
    assert off0 == 0
    assert off1 == 1

    r0 = seg.read(0)
    assert r0 is not None
    assert r0.key == b"k1"
    assert r0.value == b"v1"

    r1 = seg.read(1)
    assert r1 is not None
    assert r1.key == b"k2"
    assert r1.value == b"v2"
    seg.close()


def test_commit_log_multiple_segments(tmp_path):
    log_dir = str(tmp_path / "log")
    log = CommitLog(base_path=log_dir, max_segment_size=200, index_interval=64)
    offsets = []
    for i in range(20):
        off = log.append(key=f"key-{i}".encode(), value=f"value-{i}".encode())
        offsets.append(off)

    assert log.segment_count >= 2
    assert log.high_watermark == offsets[-1]

    for i, off in enumerate(offsets):
        rec = log.read(off)
        assert rec is not None
        assert rec.key == f"key-{i}".encode()
    log.close()


def test_batcher_compressor_pipeline():
    batcher = RecordBatcher(
        batch_size=99999,
        linger_ms=0,
        max_batch_bytes=99999,
        memory_limit=999999,
    )
    for i in range(5):
        r = ProducerRecord(topic="t", key=f"k{i}".encode(), value=f"val-{i}".encode())
        batcher.append("t", 0, r)

    batcher.close()
    batches = batcher.drain_ready()
    assert len(batches) == 1
    batch = batches[0]

    raw = batch.serialize()
    compressor = Compressor(CompressionType.ZLIB)
    compressed = compressor.compress(raw)
    decompressed = compressor.decompress(compressed)
    assert decompressed == raw

    restored, _ = ProducerBatch.deserialize(decompressed)
    assert restored.record_count == 5
    assert restored.topic == "t"


@pytest.mark.asyncio
async def test_consumer_group_rebalance_multiple_members():
    group = ConsumerGroup(group_id="test-group", session_timeout_ms=30000)
    m1 = await group.join(client_id="c1", host="h1", topics=["topicA", "topicB"])
    m2 = await group.join(client_id="c2", host="h2", topics=["topicA"])

    rebalancer = CooperativeRebalancer(AssignmentStrategy.ROUND_ROBIN)
    members = [
        MemberSubscription(member_id=m1, topics=["topicA", "topicB"]),
        MemberSubscription(member_id=m2, topics=["topicA"]),
    ]
    tp = {"topicA": [0, 1, 2, 3], "topicB": [0, 1]}

    assignment = await rebalancer.perform_rebalance(members, tp, m1)
    assert len(assignment) > 0

    all_assignments = rebalancer.get_all_assignments()
    all_assigned = []
    for parts in all_assignments.values():
        all_assigned.extend(parts)
    topic_a_parts = [p for t, p in all_assigned if t == "topicA"]
    assert sorted(topic_a_parts) == [0, 1, 2, 3]


@pytest.mark.asyncio
async def test_dlq_with_retry_exhaustion():
    dlq = DeadLetterQueue(DLQConfig(max_retries=2))
    policy = RetryPolicy(max_retries=2, jitter=False)
    retry_mgr = RetryManager(default_policy=policy)

    for attempt in range(2):
        ok = await retry_mgr.schedule_retry("m1", "orders", 0, 5, b"k", b"v", attempt=attempt)
        assert ok is True

    ok = await retry_mgr.schedule_retry("m1", "orders", 0, 5, b"k", b"v", attempt=2)
    assert ok is False

    for _ in range(2):
        dlq.record_retry("m1")
    assert dlq.should_move_to_dlq("m1", "orders") is True
    msg = await dlq.move_to_dlq(
        message_id="m1",
        original_topic="orders",
        original_partition=0,
        original_offset=5,
        key=b"k",
        value=b"v",
        error_reason="max retries exceeded",
    )
    assert msg.dlq_topic == "orders.dlq"
    assert dlq.count("orders") == 1


def test_metrics_collection_during_operations():
    MetricsCollector.reset_instance()
    mc = MetricsCollector()
    mc.record_produce(latency_ms=5.0)
    mc.record_produce(latency_ms=10.0)
    mc.record_consume(latency_ms=2.0)

    produced = mc.get_counter("messages_produced_total")
    assert produced is not None
    assert produced.value == 2.0

    consumed = mc.get_counter("messages_consumed_total")
    assert consumed is not None
    assert consumed.value == 1.0

    latency_hist = mc.get_histogram("produce_latency_ms")
    assert latency_hist is not None
    assert latency_hist.count == 2
    assert latency_hist.mean == 7.5
    MetricsCollector.reset_instance()


def test_commit_log_scan(tmp_path):
    log_dir = str(tmp_path / "scan_log")
    log = CommitLog(base_path=log_dir, max_segment_size=10000)
    for i in range(10):
        log.append(key=f"k{i}".encode(), value=f"v{i}".encode())

    records = log.scan(start_offset=3, end_offset=7)
    assert len(records) == 4
    assert records[0].offset == 3
    assert records[-1].offset == 6
    log.close()
