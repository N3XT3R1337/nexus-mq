import time
import logging
from dataclasses import dataclass, field
from typing import Optional, Dict, List, Set, Any, Tuple

from nexus_mq.broker.partition import Partition, PartitionRole, PartitionState

logger = logging.getLogger(__name__)

DEFAULT_PARTITIONS = 3
DEFAULT_REPLICATION_FACTOR = 1
DEFAULT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000
DEFAULT_RETENTION_BYTES = -1
DEFAULT_SEGMENT_BYTES = 64 * 1024 * 1024
DEFAULT_MIN_ISR = 1


@dataclass
class TopicConfig:
    partition_count: int = DEFAULT_PARTITIONS
    replication_factor: int = DEFAULT_REPLICATION_FACTOR
    retention_ms: int = DEFAULT_RETENTION_MS
    retention_bytes: int = DEFAULT_RETENTION_BYTES
    segment_bytes: int = DEFAULT_SEGMENT_BYTES
    min_isr: int = DEFAULT_MIN_ISR
    cleanup_policy: str = "delete"
    compression_type: str = "none"
    max_message_bytes: int = 1024 * 1024
    custom: Dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "partition_count": self.partition_count,
            "replication_factor": self.replication_factor,
            "retention_ms": self.retention_ms,
            "retention_bytes": self.retention_bytes,
            "segment_bytes": self.segment_bytes,
            "min_isr": self.min_isr,
            "cleanup_policy": self.cleanup_policy,
            "compression_type": self.compression_type,
            "max_message_bytes": self.max_message_bytes,
            **self.custom,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TopicConfig":
        known_keys = {
            "partition_count", "replication_factor", "retention_ms",
            "retention_bytes", "segment_bytes", "min_isr",
            "cleanup_policy", "compression_type", "max_message_bytes",
        }
        known = {k: data[k] for k in known_keys if k in data}
        custom = {k: str(v) for k, v in data.items() if k not in known_keys}
        return cls(**known, custom=custom)


@dataclass
class TopicMetadata:
    name: str
    partition_count: int
    replication_factor: int
    config: Dict[str, Any]
    partition_info: Dict[int, Dict[str, Any]]
    created_at: float = 0.0


class TopicManager:
    def __init__(self, broker_id: int, available_brokers: Optional[List[int]] = None):
        self._broker_id = broker_id
        self._available_brokers: List[int] = available_brokers or [broker_id]
        self._topics: Dict[str, TopicConfig] = {}
        self._partitions: Dict[str, Dict[int, Partition]] = {}
        self._topic_created_at: Dict[str, float] = {}

    @property
    def broker_id(self) -> int:
        return self._broker_id

    def update_available_brokers(self, brokers: List[int]) -> None:
        self._available_brokers = list(brokers)

    def list_topics(self) -> List[str]:
        return list(self._topics.keys())

    def topic_exists(self, topic: str) -> bool:
        return topic in self._topics

    def get_topic_config(self, topic: str) -> Optional[TopicConfig]:
        return self._topics.get(topic)

    def create_topic(
        self,
        topic: str,
        partition_count: int = DEFAULT_PARTITIONS,
        replication_factor: int = DEFAULT_REPLICATION_FACTOR,
        config: Optional[Dict[str, Any]] = None,
    ) -> TopicMetadata:
        if topic in self._topics:
            raise ValueError(f"Topic '{topic}' already exists")
        if partition_count < 1:
            raise ValueError("Partition count must be at least 1")
        if replication_factor < 1:
            raise ValueError("Replication factor must be at least 1")
        if replication_factor > len(self._available_brokers):
            raise ValueError(
                f"Replication factor {replication_factor} exceeds available brokers "
                f"({len(self._available_brokers)})"
            )
        topic_config = TopicConfig(
            partition_count=partition_count,
            replication_factor=replication_factor,
        )
        if config:
            for k, v in config.items():
                if hasattr(topic_config, k):
                    setattr(topic_config, k, v)
                else:
                    topic_config.custom[k] = str(v)

        self._topics[topic] = topic_config
        self._topic_created_at[topic] = time.time()
        self._partitions[topic] = {}

        assignments = self._assign_partitions(topic, partition_count, replication_factor)

        for pid, broker_ids in assignments.items():
            leader_id = broker_ids[0]
            role = PartitionRole.LEADER if leader_id == self._broker_id else PartitionRole.FOLLOWER
            partition = Partition(
                topic=topic,
                partition_id=pid,
                broker_id=self._broker_id,
                role=role,
                replica_brokers=broker_ids,
                max_segment_size=topic_config.segment_bytes,
            )
            self._partitions[topic][pid] = partition

        logger.info(
            "Created topic '%s' with %d partitions and replication factor %d",
            topic, partition_count, replication_factor,
        )
        return self.get_topic_metadata(topic)

    def delete_topic(self, topic: str) -> None:
        if topic not in self._topics:
            raise KeyError(f"Topic '{topic}' does not exist")
        del self._topics[topic]
        self._partitions.pop(topic, None)
        self._topic_created_at.pop(topic, None)
        logger.info("Deleted topic '%s'", topic)

    def get_partition(self, topic: str, partition_id: int) -> Optional[Partition]:
        topic_partitions = self._partitions.get(topic)
        if topic_partitions is None:
            return None
        return topic_partitions.get(partition_id)

    def get_all_partitions(self, topic: str) -> Dict[int, Partition]:
        return dict(self._partitions.get(topic, {}))

    def get_partitions_for_broker(self, broker_id: int) -> List[Tuple[str, int, Partition]]:
        result = []
        for topic_name, parts in self._partitions.items():
            for pid, partition in parts.items():
                if partition.broker_id == broker_id:
                    result.append((topic_name, pid, partition))
        return result

    def get_leader_partitions(self) -> List[Tuple[str, int, Partition]]:
        result = []
        for topic_name, parts in self._partitions.items():
            for pid, partition in parts.items():
                if partition.role == PartitionRole.LEADER:
                    result.append((topic_name, pid, partition))
        return result

    def get_topic_metadata(self, topic: str) -> Optional[TopicMetadata]:
        config = self._topics.get(topic)
        if config is None:
            return None
        partitions = self._partitions.get(topic, {})
        partition_info: Dict[int, Dict[str, Any]] = {}
        for pid, partition in partitions.items():
            replicas = partition.get_all_replicas()
            leader_id = -1
            isr_list = []
            replica_list = []
            for bid, replica in replicas.items():
                replica_list.append(bid)
                if replica.role == PartitionRole.LEADER:
                    leader_id = bid
                if replica.is_in_sync:
                    isr_list.append(bid)
            partition_info[pid] = {
                "leader": leader_id,
                "replicas": replica_list,
                "isr": isr_list,
                "state": partition.state.name,
                "high_watermark": partition.high_watermark,
                "log_end_offset": partition.log_end_offset,
            }
        return TopicMetadata(
            name=topic,
            partition_count=config.partition_count,
            replication_factor=config.replication_factor,
            config=config.to_dict(),
            partition_info=partition_info,
            created_at=self._topic_created_at.get(topic, 0.0),
        )

    def update_topic_config(self, topic: str, updates: Dict[str, Any]) -> TopicConfig:
        config = self._topics.get(topic)
        if config is None:
            raise KeyError(f"Topic '{topic}' does not exist")
        for k, v in updates.items():
            if hasattr(config, k) and k not in ("partition_count", "replication_factor"):
                setattr(config, k, v)
            else:
                config.custom[k] = str(v)
        return config

    def _assign_partitions(
        self, topic: str, partition_count: int, replication_factor: int
    ) -> Dict[int, List[int]]:
        brokers = self._available_brokers
        broker_count = len(brokers)
        assignments: Dict[int, List[int]] = {}
        for pid in range(partition_count):
            replicas = []
            for r in range(replication_factor):
                idx = (pid + r) % broker_count
                replicas.append(brokers[idx])
            assignments[pid] = replicas
        return assignments

    def reassign_partition(
        self, topic: str, partition_id: int, new_replicas: List[int]
    ) -> None:
        partition = self.get_partition(topic, partition_id)
        if partition is None:
            raise KeyError(f"Partition {topic}-{partition_id} not found")
        current_replicas = set(partition.get_all_replicas().keys())
        new_set = set(new_replicas)
        for bid in new_set - current_replicas:
            partition.add_replica(bid)
        for bid in current_replicas - new_set:
            partition.remove_replica(bid)
        if new_replicas and new_replicas[0] != partition.broker_id:
            if partition.role == PartitionRole.LEADER:
                partition.become_follower(partition.leader_epoch + 1, new_replicas[0])

    def get_partition_count(self, topic: str) -> int:
        parts = self._partitions.get(topic)
        if parts is None:
            return 0
        return len(parts)

    def get_all_topic_names(self) -> Set[str]:
        return set(self._topics.keys())
