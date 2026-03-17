from __future__ import annotations

import json
import copy
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, asdict
from typing import Any, Optional, List, Dict, Set

from .log import LogEntry


class StateMachine(ABC):
    @abstractmethod
    def apply(self, entry: LogEntry) -> Any:
        ...

    @abstractmethod
    def snapshot(self) -> bytes:
        ...

    @abstractmethod
    def restore(self, data: bytes) -> None:
        ...


@dataclass
class PartitionInfo:
    topic: str
    partition_id: int
    leader_broker: Optional[str] = None
    replicas: List[str] = field(default_factory=list)
    isr: List[str] = field(default_factory=list)


@dataclass
class TopicInfo:
    name: str
    partition_count: int
    replication_factor: int
    config: Dict[str, Any] = field(default_factory=dict)
    created_at: float = 0.0
    partitions: Dict[int, PartitionInfo] = field(default_factory=dict)


@dataclass
class ConsumerGroupMember:
    member_id: str
    client_host: str
    assignments: List[Dict[str, Any]] = field(default_factory=list)
    joined_at: float = 0.0
    last_heartbeat: float = 0.0


@dataclass
class ConsumerGroupInfo:
    group_id: str
    state: str = "EMPTY"
    generation: int = 0
    protocol: str = "range"
    leader: Optional[str] = None
    members: Dict[str, ConsumerGroupMember] = field(default_factory=dict)
    offsets: Dict[str, Dict[int, int]] = field(default_factory=dict)


class ClusterStateMachine(StateMachine):
    def __init__(self):
        self._topics: Dict[str, TopicInfo] = {}
        self._consumer_groups: Dict[str, ConsumerGroupInfo] = {}
        self._brokers: Dict[str, Dict[str, Any]] = {}
        self._last_applied_index: int = 0
        self._last_applied_term: int = 0
        self._version: int = 0

    @property
    def version(self) -> int:
        return self._version

    @property
    def last_applied_index(self) -> int:
        return self._last_applied_index

    def apply(self, entry: LogEntry) -> Any:
        if entry.index <= self._last_applied_index:
            return None

        handlers = {
            "create_topic": self._apply_create_topic,
            "delete_topic": self._apply_delete_topic,
            "assign_partitions": self._apply_assign_partitions,
            "update_isr": self._apply_update_isr,
            "create_consumer_group": self._apply_create_consumer_group,
            "join_consumer_group": self._apply_join_consumer_group,
            "leave_consumer_group": self._apply_leave_consumer_group,
            "sync_consumer_group": self._apply_sync_consumer_group,
            "commit_offset": self._apply_commit_offset,
            "register_broker": self._apply_register_broker,
            "deregister_broker": self._apply_deregister_broker,
            "update_partition_leader": self._apply_update_partition_leader,
        }

        handler = handlers.get(entry.command)
        result = None
        if handler:
            result = handler(entry.data)

        self._last_applied_index = entry.index
        self._last_applied_term = entry.term
        self._version += 1
        return result

    def _apply_create_topic(self, data: Dict[str, Any]) -> Dict[str, Any]:
        name = data["name"]
        if name in self._topics:
            return {"error": "topic_exists", "topic": name}
        partition_count = data.get("partition_count", 1)
        replication_factor = data.get("replication_factor", 1)
        topic = TopicInfo(
            name=name,
            partition_count=partition_count,
            replication_factor=replication_factor,
            config=data.get("config", {}),
            created_at=data.get("timestamp", time.time()),
        )
        for pid in range(partition_count):
            topic.partitions[pid] = PartitionInfo(
                topic=name,
                partition_id=pid,
            )
        self._topics[name] = topic
        return {"success": True, "topic": name}

    def _apply_delete_topic(self, data: Dict[str, Any]) -> Dict[str, Any]:
        name = data["name"]
        if name not in self._topics:
            return {"error": "topic_not_found", "topic": name}
        del self._topics[name]
        for group in self._consumer_groups.values():
            group.offsets.pop(name, None)
        return {"success": True, "topic": name}

    def _apply_assign_partitions(self, data: Dict[str, Any]) -> Dict[str, Any]:
        topic_name = data["topic"]
        if topic_name not in self._topics:
            return {"error": "topic_not_found"}
        topic = self._topics[topic_name]
        assignments = data["assignments"]
        for assignment in assignments:
            pid = assignment["partition_id"]
            if pid in topic.partitions:
                part = topic.partitions[pid]
                part.replicas = assignment.get("replicas", part.replicas)
                part.isr = assignment.get("isr", list(part.replicas))
                part.leader_broker = assignment.get("leader", part.replicas[0] if part.replicas else None)
        return {"success": True, "topic": topic_name}

    def _apply_update_isr(self, data: Dict[str, Any]) -> Dict[str, Any]:
        topic_name = data["topic"]
        partition_id = data["partition_id"]
        new_isr = data["isr"]
        if topic_name not in self._topics:
            return {"error": "topic_not_found"}
        topic = self._topics[topic_name]
        if partition_id not in topic.partitions:
            return {"error": "partition_not_found"}
        topic.partitions[partition_id].isr = new_isr
        return {"success": True}

    def _apply_create_consumer_group(self, data: Dict[str, Any]) -> Dict[str, Any]:
        group_id = data["group_id"]
        if group_id in self._consumer_groups:
            return {"error": "group_exists"}
        self._consumer_groups[group_id] = ConsumerGroupInfo(
            group_id=group_id,
            protocol=data.get("protocol", "range"),
        )
        return {"success": True, "group_id": group_id}

    def _apply_join_consumer_group(self, data: Dict[str, Any]) -> Dict[str, Any]:
        group_id = data["group_id"]
        member_id = data["member_id"]
        if group_id not in self._consumer_groups:
            self._consumer_groups[group_id] = ConsumerGroupInfo(group_id=group_id)
        group = self._consumer_groups[group_id]
        member = ConsumerGroupMember(
            member_id=member_id,
            client_host=data.get("client_host", ""),
            joined_at=data.get("timestamp", time.time()),
            last_heartbeat=data.get("timestamp", time.time()),
        )
        group.members[member_id] = member
        group.generation += 1
        if group.leader is None:
            group.leader = member_id
        group.state = "PREPARING_REBALANCE" if len(group.members) > 1 else "STABLE"
        return {"success": True, "generation": group.generation}

    def _apply_leave_consumer_group(self, data: Dict[str, Any]) -> Dict[str, Any]:
        group_id = data["group_id"]
        member_id = data["member_id"]
        if group_id not in self._consumer_groups:
            return {"error": "group_not_found"}
        group = self._consumer_groups[group_id]
        if member_id not in group.members:
            return {"error": "member_not_found"}
        del group.members[member_id]
        group.generation += 1
        if group.leader == member_id:
            group.leader = next(iter(group.members), None)
        if not group.members:
            group.state = "EMPTY"
        else:
            group.state = "PREPARING_REBALANCE"
        return {"success": True, "generation": group.generation}

    def _apply_sync_consumer_group(self, data: Dict[str, Any]) -> Dict[str, Any]:
        group_id = data["group_id"]
        if group_id not in self._consumer_groups:
            return {"error": "group_not_found"}
        group = self._consumer_groups[group_id]
        assignments = data.get("assignments", {})
        for member_id, member_assignments in assignments.items():
            if member_id in group.members:
                group.members[member_id].assignments = member_assignments
        group.state = "STABLE"
        return {"success": True}

    def _apply_commit_offset(self, data: Dict[str, Any]) -> Dict[str, Any]:
        group_id = data["group_id"]
        topic = data["topic"]
        partition = data["partition"]
        offset = data["offset"]
        if group_id not in self._consumer_groups:
            return {"error": "group_not_found"}
        group = self._consumer_groups[group_id]
        if topic not in group.offsets:
            group.offsets[topic] = {}
        group.offsets[topic][partition] = offset
        return {"success": True}

    def _apply_register_broker(self, data: Dict[str, Any]) -> Dict[str, Any]:
        broker_id = data["broker_id"]
        self._brokers[broker_id] = {
            "host": data.get("host", ""),
            "port": data.get("port", 0),
            "rack": data.get("rack"),
            "registered_at": data.get("timestamp", time.time()),
        }
        return {"success": True, "broker_id": broker_id}

    def _apply_deregister_broker(self, data: Dict[str, Any]) -> Dict[str, Any]:
        broker_id = data["broker_id"]
        if broker_id not in self._brokers:
            return {"error": "broker_not_found"}
        del self._brokers[broker_id]
        return {"success": True, "broker_id": broker_id}

    def _apply_update_partition_leader(self, data: Dict[str, Any]) -> Dict[str, Any]:
        topic_name = data["topic"]
        partition_id = data["partition_id"]
        new_leader = data["leader"]
        if topic_name not in self._topics:
            return {"error": "topic_not_found"}
        topic = self._topics[topic_name]
        if partition_id not in topic.partitions:
            return {"error": "partition_not_found"}
        topic.partitions[partition_id].leader_broker = new_leader
        return {"success": True}

    def get_topic(self, name: str) -> Optional[TopicInfo]:
        return self._topics.get(name)

    def list_topics(self) -> List[str]:
        return list(self._topics.keys())

    def get_consumer_group(self, group_id: str) -> Optional[ConsumerGroupInfo]:
        return self._consumer_groups.get(group_id)

    def get_broker(self, broker_id: str) -> Optional[Dict[str, Any]]:
        return self._brokers.get(broker_id)

    def list_brokers(self) -> List[str]:
        return list(self._brokers.keys())

    def snapshot(self) -> bytes:
        state = {
            "topics": {},
            "consumer_groups": {},
            "brokers": self._brokers,
            "last_applied_index": self._last_applied_index,
            "last_applied_term": self._last_applied_term,
            "version": self._version,
        }
        for name, topic in self._topics.items():
            t = asdict(topic)
            t["partitions"] = {str(k): v for k, v in t["partitions"].items()}
            state["topics"][name] = t
        for gid, group in self._consumer_groups.items():
            g = asdict(group)
            offsets_serializable = {}
            for topic_name, parts in g["offsets"].items():
                offsets_serializable[topic_name] = {str(k): v for k, v in parts.items()}
            g["offsets"] = offsets_serializable
            state["consumer_groups"][gid] = g
        return json.dumps(state, separators=(",", ":")).encode("utf-8")

    def restore(self, data: bytes) -> None:
        state = json.loads(data.decode("utf-8"))
        self._brokers = state.get("brokers", {})
        self._last_applied_index = state.get("last_applied_index", 0)
        self._last_applied_term = state.get("last_applied_term", 0)
        self._version = state.get("version", 0)
        self._topics = {}
        for name, t in state.get("topics", {}).items():
            partitions = {}
            for pid_str, pinfo in t.get("partitions", {}).items():
                pid = int(pid_str)
                partitions[pid] = PartitionInfo(**pinfo)
            topic = TopicInfo(
                name=t["name"],
                partition_count=t["partition_count"],
                replication_factor=t["replication_factor"],
                config=t.get("config", {}),
                created_at=t.get("created_at", 0.0),
                partitions=partitions,
            )
            self._topics[name] = topic
        self._consumer_groups = {}
        for gid, g in state.get("consumer_groups", {}).items():
            members = {}
            for mid, m in g.get("members", {}).items():
                members[mid] = ConsumerGroupMember(**m)
            offsets: Dict[str, Dict[int, int]] = {}
            for topic_name, parts in g.get("offsets", {}).items():
                offsets[topic_name] = {int(k): v for k, v in parts.items()}
            group = ConsumerGroupInfo(
                group_id=g["group_id"],
                state=g.get("state", "EMPTY"),
                generation=g.get("generation", 0),
                protocol=g.get("protocol", "range"),
                leader=g.get("leader"),
                members=members,
                offsets=offsets,
            )
            self._consumer_groups[gid] = group
