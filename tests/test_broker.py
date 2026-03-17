import asyncio

import pytest

from nexus_mq.broker.partition import (
    Partition, PartitionRole, PartitionState, PartitionLog, ReplicaInfo,
)
from nexus_mq.broker.topic import TopicManager, TopicConfig


class TestPartition:
    @pytest.mark.asyncio
    async def test_append_and_fetch(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1],
        )
        await p.start()
        offset = await p.append(b"key1", b"value1")
        assert offset == 0
        records = await p.fetch(0)
        assert len(records) == 1
        assert records[0]["key"] == "key1"
        assert records[0]["value"] == "value1"
        assert records[0]["offset"] == 0

    @pytest.mark.asyncio
    async def test_append_rejects_non_leader(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.FOLLOWER, replica_brokers=[1, 2],
        )
        await p.start()
        with pytest.raises(ValueError, match="non-leader"):
            await p.append(b"k", b"v")

    @pytest.mark.asyncio
    async def test_append_rejects_offline(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1],
        )
        with pytest.raises(ValueError, match="not online"):
            await p.append(b"k", b"v")

    @pytest.mark.asyncio
    async def test_high_watermark_advances(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1],
        )
        await p.start()
        assert p.high_watermark == -1
        await p.append(b"k1", b"v1")
        assert p.high_watermark == 0
        await p.append(b"k2", b"v2")
        assert p.high_watermark == 1

    @pytest.mark.asyncio
    async def test_high_watermark_multi_replica(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1, 2],
        )
        await p.start()
        await p.append(b"k1", b"v1")
        assert p.high_watermark == -1
        p.update_replica_offset(2, 0)
        assert p.high_watermark == 0

    @pytest.mark.asyncio
    async def test_leader_check(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1, 2],
        )
        assert p.role == PartitionRole.LEADER
        p.become_follower(1, 2)
        assert p.role == PartitionRole.FOLLOWER
        assert p.leader_epoch == 1
        p.become_leader(2)
        assert p.role == PartitionRole.LEADER
        assert p.leader_epoch == 2

    @pytest.mark.asyncio
    async def test_isr_management(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1, 2, 3],
        )
        await p.start()
        assert p.isr == {1, 2, 3}
        assert p.replica_count == 3
        assert not p.is_under_replicated
        p.remove_replica(3)
        assert 3 not in p.isr
        assert p.replica_count == 2
        p.add_replica(4)
        assert 4 in p.isr
        assert p.replica_count == 3

    @pytest.mark.asyncio
    async def test_mark_replica_alive(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1, 2],
        )
        await p.start()
        p.mark_replica_alive(2, False)
        replica = p.get_replica_info(2)
        assert replica is not None
        assert not replica.is_alive
        assert not replica.is_in_sync
        assert 2 not in p.isr

    @pytest.mark.asyncio
    async def test_fetch_raw(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1],
        )
        await p.start()
        await p.append(b"k1", b"v1")
        await p.append(b"k2", b"v2")
        raw = await p.fetch_raw(0, max_records=1)
        assert len(raw) == 1
        assert raw[0].key == b"k1"

    @pytest.mark.asyncio
    async def test_stats(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1],
        )
        await p.start()
        await p.append(b"key", b"value")
        stats = p.stats
        assert stats["topic"] == "test"
        assert stats["partition_id"] == 0
        assert stats["role"] == "LEADER"
        assert stats["message_count"] == 1

    @pytest.mark.asyncio
    async def test_start_and_stop(self):
        p = Partition(
            topic="test", partition_id=0, broker_id=1,
            role=PartitionRole.LEADER, replica_brokers=[1],
        )
        assert p.state == PartitionState.STARTING
        await p.start()
        assert p.state == PartitionState.ONLINE
        await p.stop()
        assert p.state == PartitionState.OFFLINE


class TestTopicManager:
    def test_create_topic(self):
        mgr = TopicManager(broker_id=1, available_brokers=[1, 2, 3])
        meta = mgr.create_topic("my-topic", partition_count=3, replication_factor=2)
        assert meta.name == "my-topic"
        assert meta.partition_count == 3
        assert meta.replication_factor == 2
        assert mgr.topic_exists("my-topic")
        assert "my-topic" in mgr.list_topics()

    def test_create_duplicate_raises(self):
        mgr = TopicManager(broker_id=1)
        mgr.create_topic("t1")
        with pytest.raises(ValueError, match="already exists"):
            mgr.create_topic("t1")

    def test_delete_topic(self):
        mgr = TopicManager(broker_id=1)
        mgr.create_topic("t1")
        mgr.delete_topic("t1")
        assert not mgr.topic_exists("t1")
        assert "t1" not in mgr.list_topics()

    def test_delete_nonexistent_raises(self):
        mgr = TopicManager(broker_id=1)
        with pytest.raises(KeyError, match="does not exist"):
            mgr.delete_topic("nope")

    def test_partition_assignment(self):
        mgr = TopicManager(broker_id=1, available_brokers=[1, 2, 3])
        mgr.create_topic("t1", partition_count=3, replication_factor=2)
        partitions = mgr.get_all_partitions("t1")
        assert len(partitions) == 3
        for pid in range(3):
            p = mgr.get_partition("t1", pid)
            assert p is not None
            assert p.topic == "t1"
            assert p.partition_id == pid

    def test_replication_factor_exceeds_brokers(self):
        mgr = TopicManager(broker_id=1, available_brokers=[1])
        with pytest.raises(ValueError, match="exceeds available brokers"):
            mgr.create_topic("t1", replication_factor=3)

    def test_get_topic_metadata(self):
        mgr = TopicManager(broker_id=1, available_brokers=[1, 2])
        mgr.create_topic("t1", partition_count=2, replication_factor=1)
        meta = mgr.get_topic_metadata("t1")
        assert meta is not None
        assert meta.name == "t1"
        assert len(meta.partition_info) == 2

    def test_get_partition_count(self):
        mgr = TopicManager(broker_id=1)
        mgr.create_topic("t1", partition_count=5)
        assert mgr.get_partition_count("t1") == 5
        assert mgr.get_partition_count("nonexistent") == 0

    def test_update_topic_config(self):
        mgr = TopicManager(broker_id=1)
        mgr.create_topic("t1")
        config = mgr.update_topic_config("t1", {"retention_ms": 3600000})
        assert config.retention_ms == 3600000

    def test_get_leader_partitions(self):
        mgr = TopicManager(broker_id=1, available_brokers=[1])
        mgr.create_topic("t1", partition_count=2, replication_factor=1)
        leaders = mgr.get_leader_partitions()
        assert len(leaders) == 2
        for topic_name, pid, partition in leaders:
            assert topic_name == "t1"
            assert partition.role == PartitionRole.LEADER

    def test_get_all_topic_names(self):
        mgr = TopicManager(broker_id=1)
        mgr.create_topic("alpha")
        mgr.create_topic("beta")
        names = mgr.get_all_topic_names()
        assert names == {"alpha", "beta"}
