from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field, field_validator


class ErrorResponse(BaseModel):
    error: str
    detail: Optional[str] = None
    status_code: int
    timestamp: datetime = Field(default_factory=datetime.utcnow)


class TopicCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255, pattern=r"^[a-zA-Z0-9._-]+$")
    partitions: int = Field(default=8, ge=1, le=10000)
    replication_factor: int = Field(default=3, ge=1, le=15)
    config: Dict[str, str] = Field(default_factory=dict)
    retention_ms: int = Field(default=604800000, ge=-1)
    cleanup_policy: str = Field(default="delete")

    @field_validator("cleanup_policy")
    @classmethod
    def validate_cleanup_policy(cls, v: str) -> str:
        allowed = {"delete", "compact", "compact,delete"}
        if v not in allowed:
            raise ValueError(f"cleanup_policy must be one of {allowed}")
        return v


class PartitionInfo(BaseModel):
    partition_id: int
    topic: str
    leader: str
    replicas: List[str]
    isr: List[str]
    begin_offset: int
    end_offset: int
    size_bytes: int
    state: str


class TopicResponse(BaseModel):
    name: str
    partitions: int
    replication_factor: int
    config: Dict[str, str]
    retention_ms: int
    cleanup_policy: str
    partition_details: List[PartitionInfo] = Field(default_factory=list)
    created_at: datetime
    message_count: int = 0
    size_bytes: int = 0


class TopicList(BaseModel):
    topics: List[TopicResponse]
    count: int


class PartitionList(BaseModel):
    topic: str
    partitions: List[PartitionInfo]
    count: int


class BrokerStatus(str, Enum):
    ONLINE = "online"
    OFFLINE = "offline"
    DEGRADED = "degraded"
    JOINING = "joining"
    LEAVING = "leaving"


class BrokerInfo(BaseModel):
    broker_id: str
    host: str
    port: int
    status: BrokerStatus
    rack: Optional[str] = None
    version: str = ""
    uptime_seconds: float = 0.0
    partitions_led: int = 0
    partitions_followed: int = 0
    disk_used_bytes: int = 0
    disk_total_bytes: int = 0
    connections_active: int = 0
    messages_in_per_sec: float = 0.0
    bytes_in_per_sec: float = 0.0
    bytes_out_per_sec: float = 0.0
    last_heartbeat: Optional[datetime] = None
    is_controller: bool = False


class BrokerList(BaseModel):
    brokers: List[BrokerInfo]
    count: int
    controller_id: Optional[str] = None


class MemberAssignment(BaseModel):
    topic: str
    partitions: List[int]


class ConsumerMemberInfo(BaseModel):
    member_id: str
    client_id: str
    host: str
    assignments: List[MemberAssignment]
    last_heartbeat: Optional[datetime] = None


class ConsumerGroupState(str, Enum):
    STABLE = "stable"
    PREPARING_REBALANCE = "preparing_rebalance"
    COMPLETING_REBALANCE = "completing_rebalance"
    DEAD = "dead"
    EMPTY = "empty"


class ConsumerGroupInfo(BaseModel):
    group_id: str
    state: ConsumerGroupState
    protocol: str = "roundrobin"
    coordinator: str = ""
    members: List[ConsumerMemberInfo] = Field(default_factory=list)
    member_count: int = 0
    topics: List[str] = Field(default_factory=list)
    created_at: Optional[datetime] = None


class ConsumerGroupList(BaseModel):
    groups: List[ConsumerGroupInfo]
    count: int


class PartitionLag(BaseModel):
    topic: str
    partition: int
    current_offset: int
    end_offset: int
    lag: int
    consumer_id: Optional[str] = None
    last_commit_time: Optional[datetime] = None


class ConsumerLag(BaseModel):
    group_id: str
    total_lag: int
    partitions: List[PartitionLag]


class MetricsSnapshot(BaseModel):
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    broker_id: str = ""
    uptime_seconds: float = 0.0
    messages_in_total: int = 0
    messages_out_total: int = 0
    bytes_in_total: int = 0
    bytes_out_total: int = 0
    active_connections: int = 0
    topic_count: int = 0
    partition_count: int = 0
    consumer_group_count: int = 0
    under_replicated_partitions: int = 0
    offline_partitions: int = 0
    leader_election_rate: float = 0.0
    unclean_leader_elections: int = 0
    request_rate: float = 0.0
    error_rate: float = 0.0
    disk_used_bytes: int = 0
    disk_total_bytes: int = 0
    memory_used_bytes: int = 0
    cpu_usage_percent: float = 0.0
    gc_collections: int = 0
    gc_pause_ms: float = 0.0


class ThroughputMetrics(BaseModel):
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    messages_in_per_sec: float = 0.0
    messages_out_per_sec: float = 0.0
    bytes_in_per_sec: float = 0.0
    bytes_out_per_sec: float = 0.0
    requests_per_sec: float = 0.0
    produce_requests_per_sec: float = 0.0
    fetch_requests_per_sec: float = 0.0
    per_topic: Dict[str, Dict[str, float]] = Field(default_factory=dict)


class LatencyMetrics(BaseModel):
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    produce_latency_p50_ms: float = 0.0
    produce_latency_p95_ms: float = 0.0
    produce_latency_p99_ms: float = 0.0
    produce_latency_max_ms: float = 0.0
    fetch_latency_p50_ms: float = 0.0
    fetch_latency_p95_ms: float = 0.0
    fetch_latency_p99_ms: float = 0.0
    fetch_latency_max_ms: float = 0.0
    commit_latency_p50_ms: float = 0.0
    commit_latency_p95_ms: float = 0.0
    commit_latency_p99_ms: float = 0.0
    request_queue_time_ms: float = 0.0
    response_send_time_ms: float = 0.0
    total_time_p50_ms: float = 0.0
    total_time_p95_ms: float = 0.0
    total_time_p99_ms: float = 0.0


class DLQMessage(BaseModel):
    message_id: str
    original_topic: str
    original_partition: int
    original_offset: int
    key: Optional[str] = None
    value: str
    headers: Dict[str, str] = Field(default_factory=dict)
    error_reason: str = ""
    retry_count: int = 0
    first_failure_at: datetime
    last_failure_at: datetime
    size_bytes: int = 0


class DLQBrowseResponse(BaseModel):
    topic: str
    messages: List[DLQMessage]
    total_count: int
    offset: int = 0
    limit: int = 100
    has_more: bool = False


class RedriveRequest(BaseModel):
    count: Optional[int] = None
    filter_reason: Optional[str] = None
    target_topic: Optional[str] = None


class RedriveResponse(BaseModel):
    topic: str
    redriven_count: int
    failed_count: int
    errors: List[str] = Field(default_factory=list)


class ClusterNodeStatus(BaseModel):
    node_id: str
    host: str
    port: int
    status: BrokerStatus
    is_controller: bool
    uptime_seconds: float
    last_seen: Optional[datetime] = None


class ClusterStatus(BaseModel):
    cluster_name: str
    cluster_id: str = ""
    status: str
    controller_id: Optional[str] = None
    nodes: List[ClusterNodeStatus]
    node_count: int
    online_count: int
    topic_count: int
    total_partitions: int
    under_replicated: int
    offline_partitions: int
    version: str = ""
    started_at: Optional[datetime] = None
