import asyncio
import hashlib
import json
import struct
import time
from dataclasses import dataclass, field
from typing import Optional, Any
from collections import defaultdict

from nexus_mq.protocol.frames import (
    Frame,
    FrameType,
    FrameFlags,
    FrameEncoder,
    FrameDecoder,
    HEADER_SIZE,
)
from nexus_mq.producer.batcher import RecordBatcher, ProducerRecord, ProducerBatch
from nexus_mq.producer.compressor import Compressor, CompressionType


@dataclass
class RecordMetadata:
    topic: str
    partition: int
    offset: int
    timestamp_ms: int
    serialized_key_size: int
    serialized_value_size: int

    @property
    def total_size(self) -> int:
        return self.serialized_key_size + self.serialized_value_size


@dataclass
class BrokerMetadata:
    node_id: int
    host: str
    port: int
    rack: Optional[str] = None


@dataclass
class PartitionMetadata:
    partition_id: int
    leader: int
    replicas: list[int] = field(default_factory=list)
    isr: list[int] = field(default_factory=list)


@dataclass
class TopicMetadata:
    topic: str
    partitions: list[PartitionMetadata] = field(default_factory=list)
    partition_count: int = 0

    def __post_init__(self) -> None:
        if self.partition_count == 0:
            self.partition_count = len(self.partitions)


@dataclass
class ProducerConfig:
    batch_size: int = 16384
    linger_ms: int = 5
    max_request_size: int = 1048576
    buffer_memory: int = 33554432
    acks: int = 1
    retries: int = 3
    retry_backoff_ms: int = 100
    max_retry_backoff_ms: int = 10000
    metadata_refresh_ms: int = 300000
    compression_type: CompressionType = CompressionType.NONE
    request_timeout_ms: int = 30000
    max_in_flight: int = 5
    connection_timeout_ms: int = 10000


class BrokerConnection:
    def __init__(self, host: str, port: int, config: ProducerConfig):
        self._host = host
        self._port = port
        self._config = config
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._encoder = FrameEncoder()
        self._decoder = FrameDecoder()
        self._pending: dict[int, asyncio.Future] = {}
        self._connected = False
        self._read_task: Optional[asyncio.Task] = None
        self._lock = asyncio.Lock()

    @property
    def is_connected(self) -> bool:
        return self._connected

    async def connect(self) -> None:
        timeout = self._config.connection_timeout_ms / 1000.0
        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(self._host, self._port),
            timeout=timeout,
        )
        self._connected = True
        self._read_task = asyncio.create_task(self._read_loop())

    async def _read_loop(self) -> None:
        try:
            while self._connected and self._reader is not None:
                data = await self._reader.read(65536)
                if not data:
                    break
                self._decoder.feed(data)
                for frame in self._decoder.decode_all():
                    future = self._pending.pop(frame.correlation_id, None)
                    if future is not None and not future.done():
                        future.set_result(frame)
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            self._connected = False
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(ConnectionError("Connection lost"))
            self._pending.clear()

    async def send_frame(self, frame_type: FrameType, payload: bytes,
                         flags: int = FrameFlags.NONE) -> Frame:
        async with self._lock:
            if not self._connected:
                raise ConnectionError("Not connected to broker")

            data, corr_id = self._encoder.encode_request(frame_type, payload, flags)
            future: asyncio.Future = asyncio.get_event_loop().create_future()
            self._pending[corr_id] = future

            self._writer.write(data)
            await self._writer.drain()

        timeout = self._config.request_timeout_ms / 1000.0
        try:
            return await asyncio.wait_for(future, timeout=timeout)
        except asyncio.TimeoutError:
            self._pending.pop(corr_id, None)
            raise

    async def close(self) -> None:
        self._connected = False
        if self._read_task is not None:
            self._read_task.cancel()
            try:
                await self._read_task
            except asyncio.CancelledError:
                pass
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
        self._decoder.reset()


class ConnectionPool:
    def __init__(self, config: ProducerConfig):
        self._config = config
        self._connections: dict[str, BrokerConnection] = {}
        self._lock = asyncio.Lock()

    async def get_connection(self, host: str, port: int) -> BrokerConnection:
        key = f"{host}:{port}"
        async with self._lock:
            conn = self._connections.get(key)
            if conn is not None and conn.is_connected:
                return conn

            conn = BrokerConnection(host, port, self._config)
            await conn.connect()
            self._connections[key] = conn
            return conn

    async def remove_connection(self, host: str, port: int) -> None:
        key = f"{host}:{port}"
        async with self._lock:
            conn = self._connections.pop(key, None)
            if conn is not None:
                await conn.close()

    async def close_all(self) -> None:
        async with self._lock:
            for conn in self._connections.values():
                await conn.close()
            self._connections.clear()


class PartitionSelector:
    def __init__(self) -> None:
        self._round_robin_counters: dict[str, int] = defaultdict(int)

    def select_partition(self, topic: str, key: Optional[bytes],
                         partition_count: int) -> int:
        if partition_count <= 0:
            raise ValueError("Partition count must be positive")

        if key is not None:
            key_hash = int(hashlib.md5(key).hexdigest(), 16)
            return key_hash % partition_count

        counter = self._round_robin_counters[topic]
        self._round_robin_counters[topic] = (counter + 1) % partition_count
        return counter


class NexusProducer:
    def __init__(self, config: Optional[ProducerConfig] = None):
        self._config = config or ProducerConfig()
        self._pool = ConnectionPool(self._config)
        self._batcher = RecordBatcher(
            batch_size=self._config.batch_size,
            linger_ms=self._config.linger_ms,
            max_batch_bytes=self._config.max_request_size,
            memory_limit=self._config.buffer_memory,
        )
        self._compressor = Compressor(self._config.compression_type)
        self._selector = PartitionSelector()
        self._topic_metadata: dict[str, TopicMetadata] = {}
        self._brokers: dict[int, BrokerMetadata] = {}
        self._bootstrap_host: Optional[str] = None
        self._bootstrap_port: Optional[int] = None
        self._sender_task: Optional[asyncio.Task] = None
        self._metadata_task: Optional[asyncio.Task] = None
        self._closed = False
        self._flush_event = asyncio.Event()
        self._in_flight: int = 0
        self._in_flight_lock = asyncio.Lock()

    async def connect(self, broker_address: str) -> None:
        if ":" in broker_address:
            host, port_str = broker_address.rsplit(":", 1)
            self._bootstrap_host = host
            self._bootstrap_port = int(port_str)
        else:
            self._bootstrap_host = broker_address
            self._bootstrap_port = 9092

        await self._pool.get_connection(self._bootstrap_host, self._bootstrap_port)
        await self._refresh_metadata()

        self._sender_task = asyncio.create_task(self._sender_loop())
        self._metadata_task = asyncio.create_task(self._metadata_refresh_loop())

    async def send(
        self,
        topic: str,
        key: Optional[bytes],
        value: bytes,
        headers: Optional[dict[str, bytes]] = None,
    ) -> RecordMetadata:
        if self._closed:
            raise RuntimeError("Producer is closed")

        if isinstance(key, str):
            key = key.encode("utf-8")
        if isinstance(value, str):
            value = value.encode("utf-8")

        meta = self._topic_metadata.get(topic)
        partition_count = meta.partition_count if meta else 1

        partition = self._selector.select_partition(topic, key, partition_count)

        record = ProducerRecord(
            topic=topic,
            key=key,
            value=value,
            headers=headers or {},
            partition=partition,
        )

        future = self._batcher.append(topic, partition, record)
        if future is None:
            await self.flush()
            future = self._batcher.append(topic, partition, record)
            if future is None:
                raise RuntimeError("Failed to append record after flush")

        self._flush_event.set()

        offset = await future

        return RecordMetadata(
            topic=topic,
            partition=partition,
            offset=offset,
            timestamp_ms=record.timestamp_ms,
            serialized_key_size=len(key) if key else 0,
            serialized_value_size=len(value),
        )

    async def _sender_loop(self) -> None:
        try:
            while not self._closed or self._batcher.has_pending():
                self._flush_event.clear()

                batches = self._batcher.drain_ready()
                if batches:
                    send_tasks = [self._send_batch(batch) for batch in batches]
                    await asyncio.gather(*send_tasks, return_exceptions=True)

                if not self._closed:
                    try:
                        await asyncio.wait_for(
                            self._flush_event.wait(),
                            timeout=self._config.linger_ms / 1000.0,
                        )
                    except asyncio.TimeoutError:
                        pass
        except asyncio.CancelledError:
            pass

    async def _send_batch(self, batch: ProducerBatch) -> None:
        batch_data = batch.serialize()

        if self._config.compression_type != CompressionType.NONE:
            batch_data = self._compressor.compress(batch_data)
            flags = FrameFlags.BATCH | FrameFlags.COMPRESSED
        else:
            flags = FrameFlags.BATCH

        if self._config.acks != 0:
            flags |= FrameFlags.REQUIRES_ACK

        leader_id = self._find_leader(batch.topic, batch.partition)
        broker = self._brokers.get(leader_id) if leader_id is not None else None

        host = broker.host if broker else self._bootstrap_host
        port = broker.port if broker else self._bootstrap_port

        last_error: Optional[Exception] = None
        for attempt in range(self._config.retries + 1):
            try:
                async with self._in_flight_lock:
                    self._in_flight += 1

                try:
                    conn = await self._pool.get_connection(host, port)
                    response = await conn.send_frame(
                        FrameType.PRODUCE, batch_data, flags
                    )

                    if response.command_type == FrameType.ERROR:
                        error_code, error_msg = FrameDecoder.parse_error_payload(
                            response.payload
                        )
                        raise RuntimeError(f"Broker error {error_code}: {error_msg}")

                    if len(response.payload) >= 8:
                        base_offset = struct.unpack("!q", response.payload[:8])[0]
                    else:
                        base_offset = 0

                    batch.complete(base_offset)
                    return
                finally:
                    async with self._in_flight_lock:
                        self._in_flight -= 1

            except Exception as e:
                last_error = e
                if attempt < self._config.retries:
                    backoff = min(
                        self._config.retry_backoff_ms * (2 ** attempt),
                        self._config.max_retry_backoff_ms,
                    )
                    await asyncio.sleep(backoff / 1000.0)
                    await self._pool.remove_connection(host, port)

        batch.fail(last_error or RuntimeError("Send failed after retries"))

    def _find_leader(self, topic: str, partition: int) -> Optional[int]:
        meta = self._topic_metadata.get(topic)
        if meta is None:
            return None
        for p in meta.partitions:
            if p.partition_id == partition:
                return p.leader
        return None

    async def _refresh_metadata(self) -> None:
        try:
            conn = await self._pool.get_connection(
                self._bootstrap_host, self._bootstrap_port
            )
            response = await conn.send_frame(FrameType.METADATA, b"")
            self._parse_metadata_response(response.payload)
        except Exception:
            pass

    def _parse_metadata_response(self, payload: bytes) -> None:
        if len(payload) < 4:
            return

        try:
            pos = 0
            broker_count = struct.unpack("!I", payload[pos:pos + 4])[0]
            pos += 4

            for _ in range(broker_count):
                if pos + 8 > len(payload):
                    return
                node_id = struct.unpack("!i", payload[pos:pos + 4])[0]
                pos += 4
                host_len = struct.unpack("!H", payload[pos:pos + 2])[0]
                pos += 2
                host = payload[pos:pos + host_len].decode("utf-8")
                pos += host_len
                port = struct.unpack("!H", payload[pos:pos + 2])[0]
                pos += 2
                self._brokers[node_id] = BrokerMetadata(
                    node_id=node_id, host=host, port=port
                )

            if pos + 4 > len(payload):
                return
            topic_count = struct.unpack("!I", payload[pos:pos + 4])[0]
            pos += 4

            for _ in range(topic_count):
                if pos + 2 > len(payload):
                    return
                topic_len = struct.unpack("!H", payload[pos:pos + 2])[0]
                pos += 2
                topic_name = payload[pos:pos + topic_len].decode("utf-8")
                pos += topic_len

                if pos + 4 > len(payload):
                    return
                part_count = struct.unpack("!I", payload[pos:pos + 4])[0]
                pos += 4

                partitions: list[PartitionMetadata] = []
                for _ in range(part_count):
                    if pos + 4 > len(payload):
                        return
                    pid = struct.unpack("!i", payload[pos:pos + 4])[0]
                    pos += 4
                    leader = struct.unpack("!i", payload[pos:pos + 4])[0]
                    pos += 4

                    replica_count = struct.unpack("!I", payload[pos:pos + 4])[0]
                    pos += 4
                    replicas = list(struct.unpack(
                        f"!{replica_count}i", payload[pos:pos + 4 * replica_count]
                    ))
                    pos += 4 * replica_count

                    isr_count = struct.unpack("!I", payload[pos:pos + 4])[0]
                    pos += 4
                    isr = list(struct.unpack(
                        f"!{isr_count}i", payload[pos:pos + 4 * isr_count]
                    ))
                    pos += 4 * isr_count

                    partitions.append(PartitionMetadata(
                        partition_id=pid, leader=leader,
                        replicas=replicas, isr=isr,
                    ))

                self._topic_metadata[topic_name] = TopicMetadata(
                    topic=topic_name, partitions=partitions,
                )
        except (struct.error, IndexError):
            pass

    async def _metadata_refresh_loop(self) -> None:
        try:
            while not self._closed:
                await asyncio.sleep(self._config.metadata_refresh_ms / 1000.0)
                await self._refresh_metadata()
        except asyncio.CancelledError:
            pass

    async def flush(self) -> None:
        self._batcher.close()
        batches = self._batcher.drain_all()
        if batches:
            tasks = [self._send_batch(batch) for batch in batches]
            await asyncio.gather(*tasks, return_exceptions=True)
        self._batcher = RecordBatcher(
            batch_size=self._config.batch_size,
            linger_ms=self._config.linger_ms,
            max_batch_bytes=self._config.max_request_size,
            memory_limit=self._config.buffer_memory,
        )

    async def close(self) -> None:
        self._closed = True
        await self.flush()

        if self._sender_task is not None:
            self._sender_task.cancel()
            try:
                await self._sender_task
            except asyncio.CancelledError:
                pass

        if self._metadata_task is not None:
            self._metadata_task.cancel()
            try:
                await self._metadata_task
            except asyncio.CancelledError:
                pass

        await self._pool.close_all()

    @property
    def metrics(self) -> dict[str, Any]:
        return {
            "in_flight": self._in_flight,
            "pending_records": self._batcher.pending_count(),
            "buffer_memory_used": self._batcher.total_memory,
            "buffer_memory_available": self._batcher.memory_available,
            "compression_ratio": self._compressor.stats.ratio,
            "known_brokers": len(self._brokers),
            "known_topics": len(self._topic_metadata),
        }
