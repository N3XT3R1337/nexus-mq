import os
from dataclasses import dataclass, field, fields
from typing import Any, Dict, List, Optional


def _env(key: str, default: Any = None) -> Optional[str]:
    return os.environ.get(f"NEXUS_{key}", default)


def _env_int(key: str, default: int = 0) -> int:
    raw = _env(key)
    if raw is None:
        return default
    return int(raw)


def _env_float(key: str, default: float = 0.0) -> float:
    raw = _env(key)
    if raw is None:
        return default
    return float(raw)


def _env_bool(key: str, default: bool = False) -> bool:
    raw = _env(key)
    if raw is None:
        return default
    return raw.lower() in ("1", "true", "yes", "on")


def _env_list(key: str, default: Optional[List[str]] = None) -> List[str]:
    raw = _env(key)
    if raw is None:
        return default or []
    return [s.strip() for s in raw.split(",") if s.strip()]


@dataclass
class BrokerConfig:
    host: str = "0.0.0.0"
    port: int = 9600
    max_connections: int = 1024
    max_message_size: int = 10 * 1024 * 1024
    session_timeout_ms: int = 30000
    heartbeat_interval_ms: int = 10000
    replication_factor: int = 3
    min_insync_replicas: int = 2
    default_partitions: int = 8
    socket_send_buffer: int = 128 * 1024
    socket_recv_buffer: int = 128 * 1024


@dataclass
class StorageConfig:
    data_dir: str = "/var/lib/nexus-mq"
    segment_size: int = 1073741824
    index_interval: int = 4096
    log_flush_interval_ms: int = 1000
    log_flush_interval_messages: int = 10000
    retention_hours: int = 168
    retention_bytes: int = -1
    compaction_enabled: bool = True
    compaction_interval_ms: int = 300000
    max_compaction_lag_ms: int = 86400000


@dataclass
class ProducerConfig:
    acks: str = "all"
    batch_size: int = 16384
    linger_ms: int = 5
    compression_type: str = "lz4"
    max_in_flight: int = 5
    retries: int = 3
    retry_backoff_ms: int = 100
    idempotent: bool = True
    buffer_memory: int = 33554432


@dataclass
class ConsumerConfig:
    fetch_min_bytes: int = 1
    fetch_max_bytes: int = 52428800
    fetch_max_wait_ms: int = 500
    max_poll_records: int = 500
    auto_commit_enabled: bool = True
    auto_commit_interval_ms: int = 5000
    offset_reset: str = "latest"
    isolation_level: str = "read_committed"
    max_poll_interval_ms: int = 300000


@dataclass
class MetricsConfig:
    enabled: bool = True
    port: int = 9601
    collection_interval_ms: int = 5000
    retention_minutes: int = 60
    export_prometheus: bool = False
    export_endpoint: str = ""


@dataclass
class DLQConfig:
    enabled: bool = True
    max_retries: int = 3
    retry_backoff_ms: int = 1000
    retention_hours: int = 720
    max_dlq_size: int = 1000000
    redrive_batch_size: int = 100


@dataclass
class BackpressureConfig:
    enabled: bool = True
    high_watermark: float = 0.8
    low_watermark: float = 0.6
    max_queue_size: int = 100000
    rate_limit_per_sec: int = 0
    adaptive: bool = True
    check_interval_ms: int = 1000


@dataclass
class NexusConfig:
    node_id: str = ""
    admin_port: int = 9700
    peers: List[str] = field(default_factory=list)
    log_level: str = "INFO"
    cluster_name: str = "nexus-default"
    broker: BrokerConfig = field(default_factory=BrokerConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    producer: ProducerConfig = field(default_factory=ProducerConfig)
    consumer: ConsumerConfig = field(default_factory=ConsumerConfig)
    metrics: MetricsConfig = field(default_factory=MetricsConfig)
    dlq: DLQConfig = field(default_factory=DLQConfig)
    backpressure: BackpressureConfig = field(default_factory=BackpressureConfig)

    @classmethod
    def from_env(cls) -> "NexusConfig":
        cfg = cls(
            node_id=_env("NODE_ID", ""),
            admin_port=_env_int("ADMIN_PORT", 9700),
            peers=_env_list("PEERS"),
            log_level=_env("LOG_LEVEL", "INFO"),
            cluster_name=_env("CLUSTER_NAME", "nexus-default"),
            broker=BrokerConfig(
                host=_env("BROKER_HOST", "0.0.0.0"),
                port=_env_int("BROKER_PORT", 9600),
                max_connections=_env_int("BROKER_MAX_CONNECTIONS", 1024),
                max_message_size=_env_int("BROKER_MAX_MESSAGE_SIZE", 10 * 1024 * 1024),
                session_timeout_ms=_env_int("BROKER_SESSION_TIMEOUT_MS", 30000),
                heartbeat_interval_ms=_env_int("BROKER_HEARTBEAT_INTERVAL_MS", 10000),
                replication_factor=_env_int("BROKER_REPLICATION_FACTOR", 3),
                min_insync_replicas=_env_int("BROKER_MIN_INSYNC_REPLICAS", 2),
                default_partitions=_env_int("BROKER_DEFAULT_PARTITIONS", 8),
                socket_send_buffer=_env_int("BROKER_SOCKET_SEND_BUFFER", 128 * 1024),
                socket_recv_buffer=_env_int("BROKER_SOCKET_RECV_BUFFER", 128 * 1024),
            ),
            storage=StorageConfig(
                data_dir=_env("STORAGE_DATA_DIR", "/var/lib/nexus-mq"),
                segment_size=_env_int("STORAGE_SEGMENT_SIZE", 1073741824),
                index_interval=_env_int("STORAGE_INDEX_INTERVAL", 4096),
                log_flush_interval_ms=_env_int("STORAGE_LOG_FLUSH_INTERVAL_MS", 1000),
                log_flush_interval_messages=_env_int("STORAGE_LOG_FLUSH_INTERVAL_MESSAGES", 10000),
                retention_hours=_env_int("STORAGE_RETENTION_HOURS", 168),
                retention_bytes=_env_int("STORAGE_RETENTION_BYTES", -1),
                compaction_enabled=_env_bool("STORAGE_COMPACTION_ENABLED", True),
                compaction_interval_ms=_env_int("STORAGE_COMPACTION_INTERVAL_MS", 300000),
                max_compaction_lag_ms=_env_int("STORAGE_MAX_COMPACTION_LAG_MS", 86400000),
            ),
            producer=ProducerConfig(
                acks=_env("PRODUCER_ACKS", "all"),
                batch_size=_env_int("PRODUCER_BATCH_SIZE", 16384),
                linger_ms=_env_int("PRODUCER_LINGER_MS", 5),
                compression_type=_env("PRODUCER_COMPRESSION_TYPE", "lz4"),
                max_in_flight=_env_int("PRODUCER_MAX_IN_FLIGHT", 5),
                retries=_env_int("PRODUCER_RETRIES", 3),
                retry_backoff_ms=_env_int("PRODUCER_RETRY_BACKOFF_MS", 100),
                idempotent=_env_bool("PRODUCER_IDEMPOTENT", True),
                buffer_memory=_env_int("PRODUCER_BUFFER_MEMORY", 33554432),
            ),
            consumer=ConsumerConfig(
                fetch_min_bytes=_env_int("CONSUMER_FETCH_MIN_BYTES", 1),
                fetch_max_bytes=_env_int("CONSUMER_FETCH_MAX_BYTES", 52428800),
                fetch_max_wait_ms=_env_int("CONSUMER_FETCH_MAX_WAIT_MS", 500),
                max_poll_records=_env_int("CONSUMER_MAX_POLL_RECORDS", 500),
                auto_commit_enabled=_env_bool("CONSUMER_AUTO_COMMIT_ENABLED", True),
                auto_commit_interval_ms=_env_int("CONSUMER_AUTO_COMMIT_INTERVAL_MS", 5000),
                offset_reset=_env("CONSUMER_OFFSET_RESET", "latest"),
                isolation_level=_env("CONSUMER_ISOLATION_LEVEL", "read_committed"),
                max_poll_interval_ms=_env_int("CONSUMER_MAX_POLL_INTERVAL_MS", 300000),
            ),
            metrics=MetricsConfig(
                enabled=_env_bool("METRICS_ENABLED", True),
                port=_env_int("METRICS_PORT", 9601),
                collection_interval_ms=_env_int("METRICS_COLLECTION_INTERVAL_MS", 5000),
                retention_minutes=_env_int("METRICS_RETENTION_MINUTES", 60),
                export_prometheus=_env_bool("METRICS_EXPORT_PROMETHEUS", False),
                export_endpoint=_env("METRICS_EXPORT_ENDPOINT", ""),
            ),
            dlq=DLQConfig(
                enabled=_env_bool("DLQ_ENABLED", True),
                max_retries=_env_int("DLQ_MAX_RETRIES", 3),
                retry_backoff_ms=_env_int("DLQ_RETRY_BACKOFF_MS", 1000),
                retention_hours=_env_int("DLQ_RETENTION_HOURS", 720),
                max_dlq_size=_env_int("DLQ_MAX_DLQ_SIZE", 1000000),
                redrive_batch_size=_env_int("DLQ_REDRIVE_BATCH_SIZE", 100),
            ),
            backpressure=BackpressureConfig(
                enabled=_env_bool("BACKPRESSURE_ENABLED", True),
                high_watermark=_env_float("BACKPRESSURE_HIGH_WATERMARK", 0.8),
                low_watermark=_env_float("BACKPRESSURE_LOW_WATERMARK", 0.6),
                max_queue_size=_env_int("BACKPRESSURE_MAX_QUEUE_SIZE", 100000),
                rate_limit_per_sec=_env_int("BACKPRESSURE_RATE_LIMIT_PER_SEC", 0),
                adaptive=_env_bool("BACKPRESSURE_ADAPTIVE", True),
                check_interval_ms=_env_int("BACKPRESSURE_CHECK_INTERVAL_MS", 1000),
            ),
        )
        cfg.validate()
        return cfg

    def merge_cli(self, **kwargs: Any) -> "NexusConfig":
        if kwargs.get("node_id"):
            self.node_id = kwargs["node_id"]
        if kwargs.get("host"):
            self.broker.host = kwargs["host"]
        if kwargs.get("port"):
            self.broker.port = kwargs["port"]
        if kwargs.get("admin_port"):
            self.admin_port = kwargs["admin_port"]
        if kwargs.get("data_dir"):
            self.storage.data_dir = kwargs["data_dir"]
        if kwargs.get("peers"):
            self.peers = [p.strip() for p in kwargs["peers"].split(",") if p.strip()]
        if kwargs.get("log_level"):
            self.log_level = kwargs["log_level"]
        self.validate()
        return self

    def validate(self) -> None:
        if self.broker.port < 1 or self.broker.port > 65535:
            raise ValueError(f"Invalid broker port: {self.broker.port}")
        if self.admin_port < 1 or self.admin_port > 65535:
            raise ValueError(f"Invalid admin port: {self.admin_port}")
        if self.broker.replication_factor < 1:
            raise ValueError(f"Replication factor must be >= 1")
        if self.broker.min_insync_replicas < 1:
            raise ValueError(f"Min insync replicas must be >= 1")
        if self.broker.min_insync_replicas > self.broker.replication_factor:
            raise ValueError(
                f"Min insync replicas ({self.broker.min_insync_replicas}) "
                f"cannot exceed replication factor ({self.broker.replication_factor})"
            )
        if self.storage.segment_size < 1024:
            raise ValueError(f"Segment size must be >= 1024 bytes")
        if self.backpressure.high_watermark <= self.backpressure.low_watermark:
            raise ValueError("High watermark must be greater than low watermark")
        if self.backpressure.high_watermark > 1.0 or self.backpressure.low_watermark < 0.0:
            raise ValueError("Watermarks must be between 0.0 and 1.0")
        valid_log_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        if self.log_level.upper() not in valid_log_levels:
            raise ValueError(f"Invalid log level: {self.log_level}")
        self.log_level = self.log_level.upper()

    def to_dict(self) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        for f in fields(self):
            val = getattr(self, f.name)
            if hasattr(val, "__dataclass_fields__"):
                sub: Dict[str, Any] = {}
                for sf in fields(val):
                    sub[sf.name] = getattr(val, sf.name)
                result[f.name] = sub
            else:
                result[f.name] = val
        return result
