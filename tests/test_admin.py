import pytest
from datetime import datetime
from pydantic import ValidationError

from nexus_mq.admin.schemas import (
    TopicCreate,
    ErrorResponse,
    ConsumerGroupState,
    MetricsSnapshot,
    BrokerInfo,
    BrokerStatus,
    TopicResponse,
    PartitionInfo,
)


def test_topic_create_validation():
    tc = TopicCreate(name="valid-topic_1.2")
    assert tc.name == "valid-topic_1.2"
    assert tc.partitions == 8
    assert tc.replication_factor == 3


def test_topic_create_name_invalid():
    with pytest.raises(ValidationError):
        TopicCreate(name="")
    with pytest.raises(ValidationError):
        TopicCreate(name="bad topic!")


def test_topic_create_partition_bounds():
    with pytest.raises(ValidationError):
        TopicCreate(name="t", partitions=0)
    with pytest.raises(ValidationError):
        TopicCreate(name="t", partitions=10001)


def test_topic_create_cleanup_policy_validation():
    tc = TopicCreate(name="t", cleanup_policy="compact")
    assert tc.cleanup_policy == "compact"
    with pytest.raises(ValidationError):
        TopicCreate(name="t", cleanup_policy="invalid")


def test_schema_serialization():
    tc = TopicCreate(
        name="my-topic",
        partitions=4,
        replication_factor=2,
        config={"retention.ms": "3600000"},
    )
    d = tc.model_dump()
    assert d["name"] == "my-topic"
    assert d["partitions"] == 4
    assert d["config"] == {"retention.ms": "3600000"}


def test_error_response_format():
    err = ErrorResponse(
        error="Not found",
        detail="Topic does not exist",
        status_code=404,
    )
    d = err.model_dump()
    assert d["error"] == "Not found"
    assert d["detail"] == "Topic does not exist"
    assert d["status_code"] == 404
    assert "timestamp" in d


def test_schema_default_values():
    tc = TopicCreate(name="t")
    assert tc.partitions == 8
    assert tc.replication_factor == 3
    assert tc.config == {}
    assert tc.retention_ms == 604800000
    assert tc.cleanup_policy == "delete"


def test_consumer_group_state_enum():
    assert ConsumerGroupState.STABLE.value == "stable"
    assert ConsumerGroupState.PREPARING_REBALANCE.value == "preparing_rebalance"
    assert ConsumerGroupState.DEAD.value == "dead"
    assert ConsumerGroupState.EMPTY.value == "empty"
    assert ConsumerGroupState("stable") == ConsumerGroupState.STABLE


def test_metrics_snapshot_defaults():
    snap = MetricsSnapshot()
    assert snap.messages_in_total == 0
    assert snap.messages_out_total == 0
    assert snap.active_connections == 0
    assert snap.uptime_seconds == 0.0


def test_broker_info_schema():
    bi = BrokerInfo(
        broker_id="1",
        host="localhost",
        port=9092,
        status=BrokerStatus.ONLINE,
    )
    assert bi.broker_id == "1"
    assert bi.status == BrokerStatus.ONLINE
    assert bi.is_controller is False
    d = bi.model_dump()
    assert d["status"] == "online"


def test_topic_response_schema():
    tr = TopicResponse(
        name="t",
        partitions=1,
        replication_factor=1,
        config={},
        retention_ms=1000,
        cleanup_policy="delete",
        created_at=datetime.utcnow(),
    )
    assert tr.message_count == 0
    assert tr.size_bytes == 0
    assert tr.partition_details == []
