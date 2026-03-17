import asyncio
import pytest

from nexus_mq.consumer.group import ConsumerGroup, GroupState, GroupStateMachine, VALID_TRANSITIONS
from nexus_mq.consumer.rebalance import (
    RangeAssignor,
    RoundRobinAssignor,
    StickyAssignor,
    MemberSubscription,
)
from nexus_mq.consumer.offset import OffsetManager, OffsetResetPolicy, OffsetAndMetadata, OffsetStore
from nexus_mq.consumer.delivery import DeliveryTracker, InFlightMessage, MessageDeduplicator


def test_group_state_machine_transitions():
    sm = GroupStateMachine()
    assert sm.state == GroupState.EMPTY
    assert sm.transition_to(GroupState.PREPARING_REBALANCE) is True
    assert sm.state == GroupState.PREPARING_REBALANCE
    assert sm.transition_to(GroupState.COMPLETING_REBALANCE) is True
    assert sm.transition_to(GroupState.STABLE) is True
    assert sm.transition_to(GroupState.EMPTY) is False
    assert sm.state == GroupState.STABLE


def test_group_state_dead_is_terminal():
    sm = GroupStateMachine()
    sm.transition_to(GroupState.PREPARING_REBALANCE)
    sm.transition_to(GroupState.DEAD)
    assert sm.state == GroupState.DEAD
    assert sm.transition_to(GroupState.EMPTY) is False
    assert sm.transition_to(GroupState.STABLE) is False


def test_range_assignor_even_distribution():
    assignor = RangeAssignor()
    members = [
        MemberSubscription(member_id="m-1", topics=["t"]),
        MemberSubscription(member_id="m-2", topics=["t"]),
    ]
    topic_partitions = {"t": [0, 1, 2, 3]}
    result = assignor.assign(members, topic_partitions)
    parts_by_member = {a.member_id: a.partitions for a in result}
    assert len(parts_by_member["m-1"]) == 2
    assert len(parts_by_member["m-2"]) == 2


def test_round_robin_assignor():
    assignor = RoundRobinAssignor()
    members = [
        MemberSubscription(member_id="a", topics=["t"]),
        MemberSubscription(member_id="b", topics=["t"]),
    ]
    topic_partitions = {"t": [0, 1, 2, 3]}
    result = assignor.assign(members, topic_partitions)
    parts_by_member = {a.member_id: a.partitions for a in result}
    assert len(parts_by_member["a"]) == 2
    assert len(parts_by_member["b"]) == 2


def test_sticky_assignor_minimal_movement():
    assignor = StickyAssignor()
    members = [
        MemberSubscription(member_id="m1", topics=["t"]),
        MemberSubscription(member_id="m2", topics=["t"]),
    ]
    tp = {"t": [0, 1, 2, 3]}

    result1 = assignor.assign(members, tp)
    first_m1 = set()
    for a in result1:
        if a.member_id == "m1":
            first_m1 = set(a.partitions)

    members.append(MemberSubscription(member_id="m3", topics=["t"]))
    result2 = assignor.assign(members, tp)
    second_m1 = set()
    for a in result2:
        if a.member_id == "m1":
            second_m1 = set(a.partitions)
    retained = first_m1 & second_m1
    assert len(retained) > 0


def test_offset_store_commit_fetch():
    store = OffsetStore()
    tp = ("my-topic", 0)
    om = OffsetAndMetadata(offset=42, metadata="test")
    store.set_committed(tp, om)
    fetched = store.get_committed(tp)
    assert fetched is not None
    assert fetched.offset == 42
    assert fetched.metadata == "test"


def test_offset_reset_policy_earliest():
    mgr = OffsetManager(
        group_id="g1",
        auto_commit=False,
        reset_policy=OffsetResetPolicy.EARLIEST,
    )
    tp = ("topic", 0)
    resolved = mgr.resolve_offset(tp, earliest=0, latest=100)
    assert resolved == 0


def test_offset_reset_policy_latest():
    mgr = OffsetManager(
        group_id="g1",
        auto_commit=False,
        reset_policy=OffsetResetPolicy.LATEST,
    )
    tp = ("topic", 0)
    resolved = mgr.resolve_offset(tp, earliest=0, latest=100)
    assert resolved == 100


def test_offset_reset_policy_none_raises():
    mgr = OffsetManager(
        group_id="g1",
        auto_commit=False,
        reset_policy=OffsetResetPolicy.NONE,
    )
    tp = ("topic", 0)
    with pytest.raises(RuntimeError):
        mgr.resolve_offset(tp, earliest=0, latest=100)


@pytest.mark.asyncio
async def test_delivery_tracker_track_and_ack():
    tracker = DeliveryTracker(max_in_flight=10)
    msg = InFlightMessage(
        topic="t", partition=0, offset=0,
        key=b"k", value=b"v", timestamp_ms=1000,
    )
    tracked = await tracker.track(msg)
    assert tracked is True
    assert tracker.in_flight_count == 1
    assert tracker.total_delivered == 1

    acked = await tracker.acknowledge(msg.message_id)
    assert acked is True
    assert tracker.in_flight_count == 0
    assert tracker.total_acknowledged == 1


def test_message_deduplicator():
    dedup = MessageDeduplicator(capacity=100)
    assert dedup.is_duplicate("msg-1") is False
    dedup.mark_seen("msg-1")
    assert dedup.is_duplicate("msg-1") is True
    assert dedup.size == 1


def test_deduplicator_capacity_eviction():
    dedup = MessageDeduplicator(capacity=3)
    for i in range(5):
        dedup.mark_seen(f"msg-{i}")
    assert dedup.size == 3
    assert dedup.is_duplicate("msg-0") is False
    assert dedup.is_duplicate("msg-4") is True


@pytest.mark.asyncio
async def test_delivery_tracker_full():
    tracker = DeliveryTracker(max_in_flight=2)
    m1 = InFlightMessage(topic="t", partition=0, offset=0, key=None, value=b"a", timestamp_ms=0)
    m2 = InFlightMessage(topic="t", partition=0, offset=1, key=None, value=b"b", timestamp_ms=0)
    m3 = InFlightMessage(topic="t", partition=0, offset=2, key=None, value=b"c", timestamp_ms=0)
    await tracker.track(m1)
    await tracker.track(m2)
    result = await tracker.track(m3)
    assert result is False
