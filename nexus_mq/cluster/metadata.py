from __future__ import annotations

import asyncio
import copy
import json
import time
from dataclasses import dataclass, field
from typing import Any, Optional, List, Dict, Set, Tuple, Callable, Awaitable


@dataclass
class PartitionMetadata:
    topic: str
    partition_id: int
    leader: Optional[str] = None
    replicas: List[str] = field(default_factory=list)
    isr: List[str] = field(default_factory=list)
    epoch: int = 0
    offline: bool = False


@dataclass
class TopicMetadata:
    name: str
    partition_count: int
    replication_factor: int
    partitions: Dict[int, PartitionMetadata] = field(default_factory=dict)
    config: Dict[str, Any] = field(default_factory=dict)
    internal: bool = False
    created_at: float = 0.0


@dataclass
class ConsumerGroupMetadata:
    group_id: str
    coordinator: Optional[str] = None
    members: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    state: str = "EMPTY"
    generation: int = 0
    subscriptions: Set[str] = field(default_factory=set)


@dataclass
class BrokerMetadata:
    broker_id: str
    host: str
    port: int
    rack: Optional[str] = None
    is_controller: bool = False
    endpoints: Dict[str, str] = field(default_factory=dict)


@dataclass
class MetadataSnapshot:
    version: int
    topics: Dict[str, TopicMetadata]
    brokers: Dict[str, BrokerMetadata]
    consumer_groups: Dict[str, ConsumerGroupMetadata]
    controller_id: Optional[str]
    timestamp: float


class ClusterMetadata:
    def __init__(
        self,
        cluster_id: str = "nexus-mq-cluster",
        on_change: Optional[Callable[[str, Dict[str, Any]], Awaitable[None]]] = None,
    ):
        self._cluster_id = cluster_id
        self._on_change = on_change
        self._topics: Dict[str, TopicMetadata] = {}
        self._brokers: Dict[str, BrokerMetadata] = {}
        self._consumer_groups: Dict[str, ConsumerGroupMetadata] = {}
        self._controller_id: Optional[str] = None
        self._version = 0
        self._lock = asyncio.Lock()
        self._propagation_task: Optional[asyncio.Task] = None
        self._pending_updates: List[Dict[str, Any]] = []
        self._subscribers: List[Callable[[MetadataSnapshot], Awaitable[None]]] = []

    @property
    def cluster_id(self) -> str:
        return self._cluster_id

    @property
    def version(self) -> int:
        return self._version

    @property
    def controller_id(self) -> Optional[str]:
        return self._controller_id

    async def start(self) -> None:
        loop = asyncio.get_event_loop()
        self._propagation_task = loop.create_task(self._propagation_loop())

    async def stop(self) -> None:
        if self._propagation_task and not self._propagation_task.done():
            self._propagation_task.cancel()
            try:
                await self._propagation_task
            except asyncio.CancelledError:
                pass

    async def _propagation_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(0.5)
                if self._pending_updates:
                    snapshot = self.get_snapshot()
                    for subscriber in self._subscribers:
                        try:
                            await subscriber(snapshot)
                        except Exception:
                            pass
                    self._pending_updates.clear()
            except asyncio.CancelledError:
                break
            except Exception:
                pass

    def subscribe(self, callback: Callable[[MetadataSnapshot], Awaitable[None]]) -> None:
        self._subscribers.append(callback)

    def unsubscribe(self, callback: Callable[[MetadataSnapshot], Awaitable[None]]) -> None:
        self._subscribers = [s for s in self._subscribers if s is not callback]

    async def _notify_change(self, change_type: str, details: Dict[str, Any]) -> None:
        self._version += 1
        self._pending_updates.append({"type": change_type, "details": details, "version": self._version})
        if self._on_change:
            await self._on_change(change_type, details)

    async def register_broker(
        self,
        broker_id: str,
        host: str,
        port: int,
        rack: Optional[str] = None,
        endpoints: Optional[Dict[str, str]] = None,
    ) -> BrokerMetadata:
        async with self._lock:
            broker = BrokerMetadata(
                broker_id=broker_id,
                host=host,
                port=port,
                rack=rack,
                endpoints=endpoints or {},
            )
            self._brokers[broker_id] = broker
            if self._controller_id is None:
                self._controller_id = broker_id
                broker.is_controller = True
            await self._notify_change("broker_registered", {"broker_id": broker_id})
            return broker

    async def deregister_broker(self, broker_id: str) -> bool:
        async with self._lock:
            if broker_id not in self._brokers:
                return False
            del self._brokers[broker_id]
            if self._controller_id == broker_id:
                self._controller_id = next(iter(self._brokers), None)
                if self._controller_id and self._controller_id in self._brokers:
                    self._brokers[self._controller_id].is_controller = True

            for topic in self._topics.values():
                for partition in topic.partitions.values():
                    if partition.leader == broker_id:
                        new_leader = None
                        for replica in partition.isr:
                            if replica != broker_id and replica in self._brokers:
                                new_leader = replica
                                break
                        partition.leader = new_leader
                        partition.epoch += 1
                        if not new_leader:
                            partition.offline = True
                    partition.isr = [r for r in partition.isr if r != broker_id]

            await self._notify_change("broker_deregistered", {"broker_id": broker_id})
            return True

    async def create_topic(
        self,
        name: str,
        partition_count: int = 1,
        replication_factor: int = 1,
        config: Optional[Dict[str, Any]] = None,
        internal: bool = False,
    ) -> Optional[TopicMetadata]:
        async with self._lock:
            if name in self._topics:
                return None

            available_brokers = list(self._brokers.keys())
            if len(available_brokers) < replication_factor:
                replication_factor = max(1, len(available_brokers))

            topic = TopicMetadata(
                name=name,
                partition_count=partition_count,
                replication_factor=replication_factor,
                config=config or {},
                internal=internal,
                created_at=time.time(),
            )

            for pid in range(partition_count):
                replicas = self._assign_replicas(available_brokers, replication_factor, pid)
                leader = replicas[0] if replicas else None
                topic.partitions[pid] = PartitionMetadata(
                    topic=name,
                    partition_id=pid,
                    leader=leader,
                    replicas=replicas,
                    isr=list(replicas),
                    epoch=0,
                )

            self._topics[name] = topic
            await self._notify_change("topic_created", {"topic": name})
            return topic

    def _assign_replicas(
        self, brokers: List[str], replication_factor: int, partition_id: int
    ) -> List[str]:
        if not brokers:
            return []
        n = len(brokers)
        replicas = []
        start = partition_id % n
        for i in range(min(replication_factor, n)):
            idx = (start + i) % n
            replicas.append(brokers[idx])
        return replicas

    async def delete_topic(self, name: str) -> bool:
        async with self._lock:
            if name not in self._topics:
                return False
            del self._topics[name]
            for group in self._consumer_groups.values():
                group.subscriptions.discard(name)
            await self._notify_change("topic_deleted", {"topic": name})
            return True

    async def update_partition_leader(
        self, topic: str, partition_id: int, leader: str, epoch: Optional[int] = None
    ) -> bool:
        async with self._lock:
            topic_meta = self._topics.get(topic)
            if not topic_meta:
                return False
            partition = topic_meta.partitions.get(partition_id)
            if not partition:
                return False
            if epoch is not None and epoch <= partition.epoch:
                return False
            partition.leader = leader
            partition.epoch = epoch if epoch is not None else partition.epoch + 1
            partition.offline = False
            await self._notify_change(
                "partition_leader_changed",
                {"topic": topic, "partition": partition_id, "leader": leader},
            )
            return True

    async def update_isr(
        self, topic: str, partition_id: int, isr: List[str]
    ) -> bool:
        async with self._lock:
            topic_meta = self._topics.get(topic)
            if not topic_meta:
                return False
            partition = topic_meta.partitions.get(partition_id)
            if not partition:
                return False
            partition.isr = list(isr)
            if partition.leader and partition.leader not in isr:
                new_leader = isr[0] if isr else None
                partition.leader = new_leader
                partition.epoch += 1
            await self._notify_change(
                "isr_updated",
                {"topic": topic, "partition": partition_id, "isr": isr},
            )
            return True

    async def register_consumer_group(
        self,
        group_id: str,
        coordinator: Optional[str] = None,
    ) -> ConsumerGroupMetadata:
        async with self._lock:
            if group_id in self._consumer_groups:
                return self._consumer_groups[group_id]
            group = ConsumerGroupMetadata(
                group_id=group_id,
                coordinator=coordinator or self._controller_id,
            )
            self._consumer_groups[group_id] = group
            await self._notify_change("consumer_group_registered", {"group_id": group_id})
            return group

    async def update_consumer_group(
        self,
        group_id: str,
        state: Optional[str] = None,
        generation: Optional[int] = None,
        members: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> bool:
        async with self._lock:
            group = self._consumer_groups.get(group_id)
            if not group:
                return False
            if state is not None:
                group.state = state
            if generation is not None:
                group.generation = generation
            if members is not None:
                group.members = members
            await self._notify_change("consumer_group_updated", {"group_id": group_id})
            return True

    async def add_consumer_group_subscription(self, group_id: str, topic: str) -> bool:
        async with self._lock:
            group = self._consumer_groups.get(group_id)
            if not group:
                return False
            group.subscriptions.add(topic)
            return True

    def get_topic(self, name: str) -> Optional[TopicMetadata]:
        return self._topics.get(name)

    def list_topics(self) -> List[str]:
        return list(self._topics.keys())

    def get_partition(self, topic: str, partition_id: int) -> Optional[PartitionMetadata]:
        topic_meta = self._topics.get(topic)
        if not topic_meta:
            return None
        return topic_meta.partitions.get(partition_id)

    def get_partition_leader(self, topic: str, partition_id: int) -> Optional[str]:
        partition = self.get_partition(topic, partition_id)
        return partition.leader if partition else None

    def get_partitions_for_broker(self, broker_id: str) -> List[Tuple[str, int]]:
        result = []
        for topic in self._topics.values():
            for pid, partition in topic.partitions.items():
                if broker_id in partition.replicas:
                    result.append((topic.name, pid))
        return result

    def get_leader_partitions_for_broker(self, broker_id: str) -> List[Tuple[str, int]]:
        result = []
        for topic in self._topics.values():
            for pid, partition in topic.partitions.items():
                if partition.leader == broker_id:
                    result.append((topic.name, pid))
        return result

    def get_isr(self, topic: str, partition_id: int) -> List[str]:
        partition = self.get_partition(topic, partition_id)
        return list(partition.isr) if partition else []

    def is_in_sync(self, topic: str, partition_id: int, broker_id: str) -> bool:
        partition = self.get_partition(topic, partition_id)
        if not partition:
            return False
        return broker_id in partition.isr

    def get_broker(self, broker_id: str) -> Optional[BrokerMetadata]:
        return self._brokers.get(broker_id)

    def list_brokers(self) -> List[str]:
        return list(self._brokers.keys())

    def get_consumer_group(self, group_id: str) -> Optional[ConsumerGroupMetadata]:
        return self._consumer_groups.get(group_id)

    def list_consumer_groups(self) -> List[str]:
        return list(self._consumer_groups.keys())

    def get_offline_partitions(self) -> List[Tuple[str, int]]:
        result = []
        for topic in self._topics.values():
            for pid, partition in topic.partitions.items():
                if partition.offline or partition.leader is None:
                    result.append((topic.name, pid))
        return result

    def get_under_replicated_partitions(self) -> List[Tuple[str, int]]:
        result = []
        for topic in self._topics.values():
            for pid, partition in topic.partitions.items():
                if len(partition.isr) < len(partition.replicas):
                    result.append((topic.name, pid))
        return result

    def get_snapshot(self) -> MetadataSnapshot:
        return MetadataSnapshot(
            version=self._version,
            topics=copy.deepcopy(self._topics),
            brokers=copy.deepcopy(self._brokers),
            consumer_groups=copy.deepcopy(self._consumer_groups),
            controller_id=self._controller_id,
            timestamp=time.time(),
        )

    def serialize(self) -> bytes:
        data: Dict[str, Any] = {
            "cluster_id": self._cluster_id,
            "version": self._version,
            "controller_id": self._controller_id,
            "topics": {},
            "brokers": {},
            "consumer_groups": {},
        }

        for name, topic in self._topics.items():
            partitions = {}
            for pid, part in topic.partitions.items():
                partitions[str(pid)] = {
                    "topic": part.topic,
                    "partition_id": part.partition_id,
                    "leader": part.leader,
                    "replicas": part.replicas,
                    "isr": part.isr,
                    "epoch": part.epoch,
                    "offline": part.offline,
                }
            data["topics"][name] = {
                "name": topic.name,
                "partition_count": topic.partition_count,
                "replication_factor": topic.replication_factor,
                "partitions": partitions,
                "config": topic.config,
                "internal": topic.internal,
                "created_at": topic.created_at,
            }

        for bid, broker in self._brokers.items():
            data["brokers"][bid] = {
                "broker_id": broker.broker_id,
                "host": broker.host,
                "port": broker.port,
                "rack": broker.rack,
                "is_controller": broker.is_controller,
                "endpoints": broker.endpoints,
            }

        for gid, group in self._consumer_groups.items():
            data["consumer_groups"][gid] = {
                "group_id": group.group_id,
                "coordinator": group.coordinator,
                "members": group.members,
                "state": group.state,
                "generation": group.generation,
                "subscriptions": list(group.subscriptions),
            }

        return json.dumps(data, separators=(",", ":")).encode("utf-8")

    def deserialize(self, raw: bytes) -> None:
        data = json.loads(raw.decode("utf-8"))
        self._cluster_id = data.get("cluster_id", self._cluster_id)
        self._version = data.get("version", 0)
        self._controller_id = data.get("controller_id")

        self._topics = {}
        for name, t in data.get("topics", {}).items():
            partitions: Dict[int, PartitionMetadata] = {}
            for pid_str, p in t.get("partitions", {}).items():
                pid = int(pid_str)
                partitions[pid] = PartitionMetadata(
                    topic=p["topic"],
                    partition_id=p["partition_id"],
                    leader=p.get("leader"),
                    replicas=p.get("replicas", []),
                    isr=p.get("isr", []),
                    epoch=p.get("epoch", 0),
                    offline=p.get("offline", False),
                )
            self._topics[name] = TopicMetadata(
                name=t["name"],
                partition_count=t["partition_count"],
                replication_factor=t["replication_factor"],
                partitions=partitions,
                config=t.get("config", {}),
                internal=t.get("internal", False),
                created_at=t.get("created_at", 0.0),
            )

        self._brokers = {}
        for bid, b in data.get("brokers", {}).items():
            self._brokers[bid] = BrokerMetadata(
                broker_id=b["broker_id"],
                host=b["host"],
                port=b["port"],
                rack=b.get("rack"),
                is_controller=b.get("is_controller", False),
                endpoints=b.get("endpoints", {}),
            )

        self._consumer_groups = {}
        for gid, g in data.get("consumer_groups", {}).items():
            self._consumer_groups[gid] = ConsumerGroupMetadata(
                group_id=g["group_id"],
                coordinator=g.get("coordinator"),
                members=g.get("members", {}),
                state=g.get("state", "EMPTY"),
                generation=g.get("generation", 0),
                subscriptions=set(g.get("subscriptions", [])),
            )
