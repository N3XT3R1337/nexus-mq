import asyncio
import json

import pytest

from nexus_mq.consensus.log import RaftLog, LogEntry
from nexus_mq.consensus.election import (
    ElectionManager, ElectionState, ElectionTimer,
    VoteTracker, VoteRequest, VoteResponse,
)
from nexus_mq.consensus.state_machine import ClusterStateMachine
from nexus_mq.consensus.raft import (
    RaftNode, NodeState, InMemoryTransport,
    AppendEntriesRequest, AppendEntriesResponse,
)


class TestRaftLog:
    def test_append_and_get(self):
        log = RaftLog()
        entry = LogEntry(index=0, term=1, command="set", data={"key": "val"})
        appended = log.append(entry)
        assert appended.index == 1
        retrieved = log.get(1)
        assert retrieved is not None
        assert retrieved.term == 1
        assert retrieved.command == "set"

    def test_auto_index_assignment(self):
        log = RaftLog()
        e1 = log.append(LogEntry(index=0, term=1, command="cmd1"))
        e2 = log.append(LogEntry(index=0, term=1, command="cmd2"))
        e3 = log.append(LogEntry(index=0, term=2, command="cmd3"))
        assert e1.index == 1
        assert e2.index == 2
        assert e3.index == 3
        assert log.last_index == 3
        assert log.last_term == 2
        assert log.length == 3

    def test_persistence(self, raft_log_path):
        log = RaftLog(storage_path=raft_log_path)
        log.append(LogEntry(index=0, term=1, command="set", data={"x": 1}))
        log.append(LogEntry(index=0, term=1, command="set", data={"x": 2}))
        log2 = RaftLog(storage_path=raft_log_path)
        assert log2.length == 2
        entry = log2.get(2)
        assert entry is not None
        assert entry.data == {"x": 2}

    def test_truncate(self):
        log = RaftLog()
        for i in range(5):
            log.append(LogEntry(index=0, term=1, command=f"cmd{i}"))
        removed = log.truncate(3)
        assert removed == 3
        assert log.length == 2
        assert log.last_index == 2

    def test_matches(self):
        log = RaftLog()
        log.append(LogEntry(index=0, term=1, command="a"))
        log.append(LogEntry(index=0, term=2, command="b"))
        assert log.matches(0, 0)
        assert log.matches(1, 1)
        assert log.matches(2, 2)
        assert not log.matches(2, 1)
        assert not log.matches(99, 1)

    def test_term_at(self):
        log = RaftLog()
        log.append(LogEntry(index=0, term=1, command="a"))
        log.append(LogEntry(index=0, term=3, command="b"))
        assert log.term_at(0) == 0
        assert log.term_at(1) == 1
        assert log.term_at(2) == 3
        assert log.term_at(99) == -1

    def test_compact(self):
        log = RaftLog()
        for i in range(5):
            log.append(LogEntry(index=0, term=1, command=f"cmd{i}"))
        removed = log.compact(3, 1)
        assert removed == 3
        assert log.length == 2
        assert log.get(4) is not None
        assert log.get(3) is None
        info = log.snapshot_info()
        assert info["snapshot_last_index"] == 3
        assert info["snapshot_last_term"] == 1

    def test_get_range(self):
        log = RaftLog()
        for i in range(5):
            log.append(LogEntry(index=0, term=1, command=f"cmd{i}"))
        entries = log.get_range(2, 4)
        assert len(entries) == 3
        assert entries[0].index == 2
        assert entries[-1].index == 4

    def test_entries_after(self):
        log = RaftLog()
        for i in range(5):
            log.append(LogEntry(index=0, term=1, command=f"cmd{i}"))
        entries = log.entries_after(3)
        assert len(entries) == 2
        assert entries[0].index == 4

    def test_apply_entries(self):
        log = RaftLog()
        log.append(LogEntry(index=0, term=1, command="a"))
        new_entries = [
            LogEntry(index=2, term=1, command="b"),
            LogEntry(index=3, term=1, command="c"),
        ]
        success = log.apply_entries(1, 1, new_entries)
        assert success
        assert log.length == 3
        assert log.get(3).command == "c"

    def test_find_conflict(self):
        log = RaftLog()
        log.append(LogEntry(index=0, term=1, command="a"))
        log.append(LogEntry(index=0, term=1, command="b"))
        conflict_entries = [
            LogEntry(index=2, term=2, command="x"),
        ]
        conflict = log.find_conflict(conflict_entries)
        assert conflict == 2

    def test_log_entry_serialization(self):
        entry = LogEntry(index=5, term=3, command="test", data={"key": "value"})
        raw = entry.serialize()
        restored = LogEntry.deserialize(raw)
        assert restored.index == 5
        assert restored.term == 3
        assert restored.command == "test"
        assert restored.data == {"key": "value"}


class TestVoteTracker:
    def test_quorum_three_nodes(self):
        tracker = VoteTracker(cluster_size=3)
        assert tracker.quorum == 2
        tracker.record_vote("self", True)
        assert not tracker.has_quorum()
        tracker.record_vote("peer1", True)
        assert tracker.has_quorum()
        assert tracker.votes_granted == 2

    def test_quorum_five_nodes(self):
        tracker = VoteTracker(cluster_size=5)
        assert tracker.quorum == 3
        tracker.record_vote("n1", True)
        tracker.record_vote("n2", True)
        assert not tracker.has_quorum()
        tracker.record_vote("n3", True)
        assert tracker.has_quorum()

    def test_is_defeated(self):
        tracker = VoteTracker(cluster_size=3)
        tracker.record_vote("self", True)
        tracker.record_vote("peer1", False)
        tracker.record_vote("peer2", False)
        assert tracker.is_defeated()

    def test_reset(self):
        tracker = VoteTracker(cluster_size=3)
        tracker.record_vote("self", True)
        tracker.reset()
        assert tracker.votes_granted == 0
        assert tracker.votes_total == 0

    def test_vote_override(self):
        tracker = VoteTracker(cluster_size=3)
        tracker.record_vote("peer1", False)
        assert tracker.votes_denied == 1
        tracker.record_vote("peer1", True)
        assert tracker.votes_granted == 1
        assert tracker.votes_denied == 0


class TestElectionManager:
    def test_begin_election(self):
        mgr = ElectionManager(
            node_id="node1", cluster_size=3, pre_vote_enabled=False,
        )
        req = mgr.begin_election(0, 0, 0)
        assert req.term == 1
        assert req.candidate_id == "node1"
        assert not req.is_pre_vote
        assert mgr.current_term == 1
        assert mgr.voted_for == "node1"
        assert mgr.state == ElectionState.VOTING

    def test_begin_pre_vote(self):
        mgr = ElectionManager(
            node_id="node1", cluster_size=3, pre_vote_enabled=True,
        )
        req = mgr.begin_pre_vote(0, 0, 0)
        assert req is not None
        assert req.is_pre_vote
        assert req.term == 1
        assert mgr.state == ElectionState.PRE_VOTE

    def test_handle_vote_request_grants(self):
        mgr = ElectionManager(node_id="node2", cluster_size=3)
        request = VoteRequest(
            term=1, candidate_id="node1", last_log_index=0, last_log_term=0,
        )
        response = mgr.handle_vote_request(request, 0, 0)
        assert response.vote_granted
        assert mgr.voted_for == "node1"

    def test_handle_vote_request_rejects_stale_term(self):
        mgr = ElectionManager(node_id="node2", cluster_size=3)
        mgr.set_term(5)
        request = VoteRequest(
            term=3, candidate_id="node1", last_log_index=0, last_log_term=0,
        )
        response = mgr.handle_vote_request(request, 0, 0)
        assert not response.vote_granted

    def test_pre_vote_request_handling(self):
        mgr = ElectionManager(node_id="node2", cluster_size=3)
        request = VoteRequest(
            term=1, candidate_id="node1",
            last_log_index=0, last_log_term=0,
            is_pre_vote=True,
        )
        response = mgr.handle_vote_request(request, 0, 0)
        assert response.vote_granted
        assert response.is_pre_vote
        assert mgr.voted_for is None


class TestClusterStateMachine:
    def test_create_and_delete_topic(self):
        sm = ClusterStateMachine()
        entry = LogEntry(index=1, term=1, command="create_topic", data={
            "name": "test-topic", "partition_count": 3, "replication_factor": 1,
        })
        result = sm.apply(entry)
        assert result["success"]
        topic = sm.get_topic("test-topic")
        assert topic is not None
        assert topic.partition_count == 3
        assert len(topic.partitions) == 3
        assert "test-topic" in sm.list_topics()
        del_entry = LogEntry(index=2, term=1, command="delete_topic", data={"name": "test-topic"})
        result = sm.apply(del_entry)
        assert result["success"]
        assert sm.get_topic("test-topic") is None

    def test_duplicate_topic_returns_error(self):
        sm = ClusterStateMachine()
        entry1 = LogEntry(index=1, term=1, command="create_topic", data={"name": "t1"})
        sm.apply(entry1)
        entry2 = LogEntry(index=2, term=1, command="create_topic", data={"name": "t1"})
        result = sm.apply(entry2)
        assert "error" in result

    def test_skip_already_applied(self):
        sm = ClusterStateMachine()
        entry = LogEntry(index=1, term=1, command="create_topic", data={"name": "t1"})
        sm.apply(entry)
        result = sm.apply(entry)
        assert result is None

    def test_register_broker(self):
        sm = ClusterStateMachine()
        entry = LogEntry(index=1, term=1, command="register_broker", data={
            "broker_id": "broker-1", "host": "localhost", "port": 9092,
        })
        result = sm.apply(entry)
        assert result["success"]
        broker = sm.get_broker("broker-1")
        assert broker is not None
        assert broker["host"] == "localhost"
        assert "broker-1" in sm.list_brokers()

    def test_consumer_group_lifecycle(self):
        sm = ClusterStateMachine()
        join_entry = LogEntry(index=1, term=1, command="join_consumer_group", data={
            "group_id": "group-1", "member_id": "m1", "client_host": "localhost",
        })
        result = sm.apply(join_entry)
        assert result["success"]
        group = sm.get_consumer_group("group-1")
        assert group is not None
        assert "m1" in group.members
        leave_entry = LogEntry(index=2, term=1, command="leave_consumer_group", data={
            "group_id": "group-1", "member_id": "m1",
        })
        result = sm.apply(leave_entry)
        assert result["success"]
        group = sm.get_consumer_group("group-1")
        assert group.state == "EMPTY"

    def test_snapshot_and_restore(self):
        sm = ClusterStateMachine()
        sm.apply(LogEntry(index=1, term=1, command="create_topic", data={
            "name": "snap-topic", "partition_count": 2,
        }))
        sm.apply(LogEntry(index=2, term=1, command="register_broker", data={
            "broker_id": "b1", "host": "h1", "port": 9092,
        }))
        snapshot = sm.snapshot()
        sm2 = ClusterStateMachine()
        sm2.restore(snapshot)
        assert sm2.get_topic("snap-topic") is not None
        assert sm2.get_topic("snap-topic").partition_count == 2
        assert sm2.get_broker("b1") is not None
        assert sm2.last_applied_index == 2
        assert sm2.version == sm.version

    def test_assign_partitions(self):
        sm = ClusterStateMachine()
        sm.apply(LogEntry(index=1, term=1, command="create_topic", data={
            "name": "t1", "partition_count": 2,
        }))
        assign_entry = LogEntry(index=2, term=1, command="assign_partitions", data={
            "topic": "t1",
            "assignments": [
                {"partition_id": 0, "replicas": ["b1", "b2"], "leader": "b1"},
                {"partition_id": 1, "replicas": ["b2", "b1"], "leader": "b2"},
            ],
        })
        result = sm.apply(assign_entry)
        assert result["success"]
        topic = sm.get_topic("t1")
        assert topic.partitions[0].leader_broker == "b1"
        assert topic.partitions[0].replicas == ["b1", "b2"]

    def test_update_isr(self):
        sm = ClusterStateMachine()
        sm.apply(LogEntry(index=1, term=1, command="create_topic", data={
            "name": "t1", "partition_count": 1,
        }))
        sm.apply(LogEntry(index=2, term=1, command="assign_partitions", data={
            "topic": "t1",
            "assignments": [{"partition_id": 0, "replicas": ["b1", "b2", "b3"]}],
        }))
        result = sm.apply(LogEntry(index=3, term=1, command="update_isr", data={
            "topic": "t1", "partition_id": 0, "isr": ["b1", "b2"],
        }))
        assert result["success"]
        topic = sm.get_topic("t1")
        assert topic.partitions[0].isr == ["b1", "b2"]

    def test_version_increments(self):
        sm = ClusterStateMachine()
        assert sm.version == 0
        sm.apply(LogEntry(index=1, term=1, command="create_topic", data={"name": "t1"}))
        assert sm.version == 1
        sm.apply(LogEntry(index=2, term=1, command="delete_topic", data={"name": "t1"}))
        assert sm.version == 2


class TestRaftNodeStateTransitions:
    @pytest.mark.asyncio
    async def test_initial_state_is_follower(self):
        transport = InMemoryTransport()
        sm = ClusterStateMachine()
        node = RaftNode(
            node_id="n1", peers=["n2", "n3"],
            transport=transport, state_machine=sm,
            pre_vote_enabled=False,
        )
        assert node.state == NodeState.FOLLOWER
        assert node.current_term == 0
        assert node.leader_id is None
        assert node.cluster_size == 3

    @pytest.mark.asyncio
    async def test_handle_append_entries_rejects_old_term(self):
        transport = InMemoryTransport()
        sm = ClusterStateMachine()
        node = RaftNode(
            node_id="n1", peers=["n2"],
            transport=transport, state_machine=sm,
            pre_vote_enabled=False,
        )
        node._current_term = 5
        req = AppendEntriesRequest(
            term=3, leader_id="n2",
            prev_log_index=0, prev_log_term=0,
            entries=[], leader_commit=0,
        )
        resp = await node.handle_append_entries(req)
        assert not resp.success
        assert resp.term == 5

    @pytest.mark.asyncio
    async def test_handle_append_entries_accepts_higher_term(self):
        transport = InMemoryTransport()
        sm = ClusterStateMachine()
        node = RaftNode(
            node_id="n1", peers=["n2"],
            transport=transport, state_machine=sm,
            pre_vote_enabled=False,
        )
        req = AppendEntriesRequest(
            term=2, leader_id="n2",
            prev_log_index=0, prev_log_term=0,
            entries=[], leader_commit=0,
        )
        resp = await node.handle_append_entries(req)
        assert resp.success
        assert node.current_term == 2
        assert node.state == NodeState.FOLLOWER
        assert node.leader_id == "n2"

    @pytest.mark.asyncio
    async def test_handle_vote_request(self):
        transport = InMemoryTransport()
        sm = ClusterStateMachine()
        node = RaftNode(
            node_id="n1", peers=["n2", "n3"],
            transport=transport, state_machine=sm,
            pre_vote_enabled=False,
        )
        vote_req = VoteRequest(
            term=1, candidate_id="n2",
            last_log_index=0, last_log_term=0,
        )
        resp = await node.handle_vote_request(vote_req)
        assert resp.vote_granted
        assert node.current_term == 1

    @pytest.mark.asyncio
    async def test_add_and_remove_peer(self):
        transport = InMemoryTransport()
        sm = ClusterStateMachine()
        node = RaftNode(
            node_id="n1", peers=["n2"],
            transport=transport, state_machine=sm,
        )
        assert node.cluster_size == 2
        node.add_peer("n3")
        assert node.cluster_size == 3
        peer_state = node.get_peer_state("n3")
        assert peer_state is not None
        node.remove_peer("n3")
        assert node.cluster_size == 2
        assert node.get_peer_state("n3") is None

    @pytest.mark.asyncio
    async def test_get_status(self):
        transport = InMemoryTransport()
        sm = ClusterStateMachine()
        node = RaftNode(
            node_id="n1", peers=["n2"],
            transport=transport, state_machine=sm,
        )
        status = node.get_status()
        assert status["node_id"] == "n1"
        assert status["state"] == "FOLLOWER"
        assert status["term"] == 0
        assert "n2" in status["peers"]
