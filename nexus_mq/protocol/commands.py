from dataclasses import dataclass, field, asdict
from typing import Any, Optional


@dataclass
class ProduceRequest:
    topic: str
    partition: int
    messages: list[dict[str, Any]]
    required_acks: int = 1
    timeout_ms: int = 30000
    transactional_id: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ProduceRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class ProduceResponse:
    topic: str
    partition: int
    offset: int
    error_code: int = 0
    error_message: str = ""
    timestamp: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ProduceResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class FetchRequest:
    topic: str
    partition: int
    offset: int
    max_bytes: int = 1048576
    min_bytes: int = 1
    max_wait_ms: int = 500
    isolation_level: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "FetchRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class FetchResponse:
    topic: str
    partition: int
    error_code: int = 0
    high_watermark: int = 0
    messages: list[dict[str, Any]] = field(default_factory=list)
    last_stable_offset: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "FetchResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class MetadataRequest:
    topics: list[str] = field(default_factory=list)
    allow_auto_topic_creation: bool = True

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "MetadataRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class BrokerMetadata:
    node_id: int
    host: str
    port: int
    rack: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "BrokerMetadata":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class PartitionMetadata:
    partition_id: int
    leader: int
    replicas: list[int] = field(default_factory=list)
    isr: list[int] = field(default_factory=list)
    error_code: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "PartitionMetadata":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class TopicMetadata:
    topic: str
    partitions: list[dict[str, Any]] = field(default_factory=list)
    error_code: int = 0
    is_internal: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TopicMetadata":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class MetadataResponse:
    brokers: list[dict[str, Any]] = field(default_factory=list)
    topics: list[dict[str, Any]] = field(default_factory=list)
    cluster_id: str = ""
    controller_id: int = -1

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "MetadataResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class OffsetCommitRequest:
    group_id: str
    topic: str
    partition: int
    offset: int
    metadata: str = ""
    retention_time_ms: int = -1

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "OffsetCommitRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class OffsetCommitResponse:
    topic: str
    partition: int
    error_code: int = 0
    error_message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "OffsetCommitResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class OffsetFetchRequest:
    group_id: str
    topics: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "OffsetFetchRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class OffsetFetchResponse:
    topics: list[dict[str, Any]] = field(default_factory=list)
    error_code: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "OffsetFetchResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class HeartbeatRequest:
    group_id: str
    generation_id: int
    member_id: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "HeartbeatRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class HeartbeatResponse:
    error_code: int = 0
    error_message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "HeartbeatResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class JoinGroupRequest:
    group_id: str
    member_id: str = ""
    protocol_type: str = "consumer"
    session_timeout_ms: int = 30000
    rebalance_timeout_ms: int = 60000
    protocols: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "JoinGroupRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class JoinGroupResponse:
    generation_id: int = 0
    protocol_name: str = ""
    leader: str = ""
    member_id: str = ""
    members: list[dict[str, Any]] = field(default_factory=list)
    error_code: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "JoinGroupResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class LeaveGroupRequest:
    group_id: str
    member_id: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "LeaveGroupRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class LeaveGroupResponse:
    error_code: int = 0
    error_message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "LeaveGroupResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class SyncGroupRequest:
    group_id: str
    generation_id: int
    member_id: str
    assignments: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SyncGroupRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class SyncGroupResponse:
    error_code: int = 0
    assignment: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SyncGroupResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class CreateTopicRequest:
    topic: str
    num_partitions: int = 1
    replication_factor: int = 1
    config: dict[str, str] = field(default_factory=dict)
    replica_assignments: dict[int, list[int]] = field(default_factory=dict)
    timeout_ms: int = 30000

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["replica_assignments"] = {str(k): v for k, v in self.replica_assignments.items()}
        return d

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CreateTopicRequest":
        filtered = {k: v for k, v in data.items() if k in cls.__dataclass_fields__}
        if "replica_assignments" in filtered:
            filtered["replica_assignments"] = {
                int(k): v for k, v in filtered["replica_assignments"].items()
            }
        return cls(**filtered)


@dataclass
class CreateTopicResponse:
    topic: str
    error_code: int = 0
    error_message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CreateTopicResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class DeleteTopicRequest:
    topic: str
    timeout_ms: int = 30000

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DeleteTopicRequest":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class DeleteTopicResponse:
    topic: str
    error_code: int = 0
    error_message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DeleteTopicResponse":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})
