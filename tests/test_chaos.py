import asyncio
import os
import struct
import time
import pytest

from nexus_mq.storage.segment import Segment, SEGMENT_MAGIC, SEGMENT_HEADER_SIZE
from nexus_mq.storage.commit_log import CommitLog
from nexus_mq.consumer.group import ConsumerGroup, GroupState, GroupStateMachine
from nexus_mq.consumer.rebalance import (
    CooperativeRebalancer,
    AssignmentStrategy,
    MemberSubscription,
    StickyAssignor,
)
from nexus_mq.backpressure.flow_control import (
    FlowController,
    FlowControlConfig,
    FlowControlState,
)
from nexus_mq.dlq.retry import CircuitBreaker, CircuitState


def test_broker_partition_failover_simulation(tmp_path):
    primary_dir = str(tmp_path / "primary")
    replica_dir = str(tmp_path / "replica")

    primary = CommitLog(base_path=primary_dir, max_segment_size=10000)
    replica = CommitLog(base_path=replica_dir, max_segment_size=10000)

    offsets = []
    for i in range(10):
        off = primary.append(key=f"k{i}".encode(), value=f"v{i}".encode())
        offsets.append(off)

    primary_records = primary.scan(start_offset=0)
    for rec in primary_records:
        replica.append(key=rec.key, value=rec.value, timestamp=rec.timestamp)

    primary.close()

    for off in offsets:
        rec = replica.read(off)
        assert rec is not None
        assert rec.key == f"k{off}".encode()
    replica.close()


@pytest.mark.asyncio
async def test_leader_election_concurrent():
    groups = []
    member_ids = []
    for i in range(5):
        g = ConsumerGroup(group_id="election-group", session_timeout_ms=30000)
        mid = await g.join(client_id=f"client-{i}", host=f"host-{i}", topics=["t"])
        groups.append(g)
        member_ids.append(mid)

    group = ConsumerGroup(group_id="combined", session_timeout_ms=30000)
    all_mids = []
    for i in range(5):
        mid = await group.join(client_id=f"c-{i}", host=f"h-{i}", topics=["t"])
        all_mids.append(mid)

    assert group.leader_id == all_mids[0]
    assert group.member_count == 5


@pytest.mark.asyncio
async def test_message_ordering_partition_reassignment():
    rebalancer = CooperativeRebalancer(AssignmentStrategy.COOPERATIVE_STICKY)
    members_v1 = [
        MemberSubscription(member_id="m1", topics=["t"]),
        MemberSubscription(member_id="m2", topics=["t"]),
    ]
    tp = {"t": [0, 1, 2, 3]}

    assign_v1 = await rebalancer.perform_rebalance(members_v1, tp, "m1")
    m1_parts_v1 = set(assign_v1)

    members_v2 = [
        MemberSubscription(member_id="m1", topics=["t"]),
        MemberSubscription(member_id="m2", topics=["t"]),
        MemberSubscription(member_id="m3", topics=["t"]),
    ]
    assign_v2 = await rebalancer.perform_rebalance(members_v2, tp, "m1")
    m1_parts_v2 = set(assign_v2)

    retained = m1_parts_v1 & m1_parts_v2
    assert len(retained) >= 1

    all_v2 = rebalancer.get_all_assignments()
    all_parts = set()
    for parts in all_v2.values():
        all_parts.update(parts)
    expected = {("t", 0), ("t", 1), ("t", 2), ("t", 3)}
    assert all_parts == expected


def test_recovery_after_corrupt_segment(tmp_path):
    seg_dir = str(tmp_path / "corrupt")
    log = CommitLog(base_path=seg_dir, max_segment_size=10000)
    for i in range(5):
        log.append(key=f"k{i}".encode(), value=f"v{i}".encode())
    log.close()

    log_files = [f for f in os.listdir(seg_dir) if f.endswith(".log")]
    assert len(log_files) > 0
    log_file_path = os.path.join(seg_dir, log_files[0])
    with open(log_file_path, "r+b") as f:
        f.seek(SEGMENT_HEADER_SIZE + 50)
        f.write(b"\xff\xff\xff\xff")

    recovered = CommitLog(base_path=seg_dir, max_segment_size=10000)
    records = recovered.scan(start_offset=0)
    assert len(records) < 5
    assert len(records) >= 1
    for rec in records:
        assert rec.key is not None
    recovered.close()


@pytest.mark.asyncio
async def test_consumer_rebalance_during_processing():
    group = ConsumerGroup(group_id="rebalance-test", session_timeout_ms=30000)
    m1 = await group.join(client_id="c1", host="h1", topics=["t"])

    rebalancer = CooperativeRebalancer(AssignmentStrategy.RANGE)
    members = [MemberSubscription(member_id=m1, topics=["t"])]
    tp = {"t": [0, 1, 2, 3]}
    a1 = await rebalancer.perform_rebalance(members, tp, m1)
    assert len(a1) == 4

    m2 = await group.join(client_id="c2", host="h2", topics=["t"])
    members.append(MemberSubscription(member_id=m2, topics=["t"]))
    a2 = await rebalancer.perform_rebalance(members, tp, m1)
    a2_m2 = await rebalancer.perform_rebalance(members, tp, m2)

    all_parts = set(a2) | set(a2_m2)
    expected = {("t", 0), ("t", 1), ("t", 2), ("t", 3)}
    assert all_parts == expected
    assert len(a2) == 2
    assert len(a2_m2) == 2


@pytest.mark.asyncio
async def test_backpressure_under_burst_load():
    config = FlowControlConfig(
        max_buffer_size=100,
        high_watermark=0.8,
        low_watermark=0.3,
        credit_initial=1000,
    )
    fc = FlowController(config)

    states_seen = set()
    for i in range(0, 110, 10):
        state = await fc.record_produce("t", 0, count=10)
        states_seen.add(state)

    assert FlowControlState.THROTTLED in states_seen or FlowControlState.BLOCKED in states_seen

    for _ in range(80):
        await fc.record_consume("t", 0, count=1)
    final_state = fc.get_state("t", 0)
    assert final_state == FlowControlState.OPEN


def test_circuit_breaker_rapid_failures():
    cb = CircuitBreaker(failure_threshold=3, recovery_timeout_ms=50.0, half_open_max_calls=2, success_threshold=2)
    for _ in range(3):
        cb.record_failure()
    assert cb.state == CircuitState.OPEN

    time.sleep(0.15)
    assert cb.state == CircuitState.HALF_OPEN

    cb.record_failure()
    assert cb.state == CircuitState.OPEN
    assert cb.metrics["total_trips"] == 2


def test_commit_log_batch_write_recovery(tmp_path):
    log_dir = str(tmp_path / "batch_log")
    log = CommitLog(base_path=log_dir, max_segment_size=10000)

    records = [(f"k{i}".encode(), f"v{i}".encode()) for i in range(50)]
    offsets = log.append_batch(records)
    assert len(offsets) == 50
    log.close()

    log2 = CommitLog(base_path=log_dir, max_segment_size=10000)
    assert log2.log_end_offset == 50
    for i, off in enumerate(offsets):
        rec = log2.read(off)
        assert rec is not None
        assert rec.value == f"v{i}".encode()
    log2.close()
