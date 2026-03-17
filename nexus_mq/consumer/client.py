import asyncio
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
from nexus_mq.consumer.offset import OffsetManager, OffsetResetPolicy, OffsetAndMetadata
from nexus_mq.consumer.group import ConsumerGroup, GroupState
from nexus_mq.consumer.rebalance import (
    CooperativeRebalancer,
    AssignmentStrategy,
    MemberSubscription,
)


TopicPartition = tuple[str, int]


@dataclass
class ConsumerRecord:
    topic: str
    partition: int
    offset: int
    key: Optional[bytes]
    value: bytes
    headers: dict[str, bytes] = field(default_factory=dict)
    timestamp_ms: int = 0

    @property
    def serialized_size(self) -> int:
        key_size = len(self.key) if self.key else 0
        headers_size = sum(len(k) + len(v) for k, v in self.headers.items())
        return key_size + len(self.value) + headers_size

    @classmethod
    def from_payload(cls, data: bytes, offset: int = 0) -> tuple["ConsumerRecord", int]:
        pos = offset

        topic_len = struct.unpack("!H", data[pos:pos + 2])[0]
        pos += 2
        topic = data[pos:pos + topic_len].decode("utf-8")
        pos += topic_len

        partition = struct.unpack("!i", data[pos:pos + 4])[0]
        pos += 4

        rec_offset = struct.unpack("!q", data[pos:pos + 8])[0]
        pos += 8

        timestamp_ms = struct.unpack("!q", data[pos:pos + 8])[0]
        pos += 8

        key_len = struct.unpack("!i", data[pos:pos + 4])[0]
        pos += 4
        if key_len >= 0:
            key = data[pos:pos + key_len]
            pos += key_len
        else:
            key = None

        value_len = struct.unpack("!I", data[pos:pos + 4])[0]
        pos += 4
        value = data[pos:pos + value_len]
        pos += value_len

        header_count = struct.unpack("!H", data[pos:pos + 2])[0]
        pos += 2
        headers: dict[str, bytes] = {}
        for _ in range(header_count):
            hk_len = struct.unpack("!H", data[pos:pos + 2])[0]
            pos += 2
            hk = data[pos:pos + hk_len].decode("utf-8")
            pos += hk_len
            hv_len = struct.unpack("!I", data[pos:pos + 4])[0]
            pos += 4
            hv = data[pos:pos + hv_len]
            pos += hv_len
            headers[hk] = hv

        record = cls(
            topic=topic,
            partition=partition,
            offset=rec_offset,
            key=key,
            value=value,
            headers=headers,
            timestamp_ms=timestamp_ms,
        )
        return record, pos


@dataclass
class ConsumerConfig:
    group_id: str = "default-group"
    auto_commit: bool = True
    auto_commit_interval_ms: int = 5000
    session_timeout_ms: int = 30000
    heartbeat_interval_ms: int = 3000
    max_poll_records: int = 500
    max_poll_interval_ms: int = 300000
    fetch_min_bytes: int = 1
    fetch_max_bytes: int = 52428800
    fetch_max_wait_ms: int = 500
    offset_reset: OffsetResetPolicy = OffsetResetPolicy.LATEST
    assignment_strategy: AssignmentStrategy = AssignmentStrategy.COOPERATIVE_STICKY
    connection_timeout_ms: int = 10000
    request_timeout_ms: int = 30000
    key_deserializer: Optional[Any] = None
    value_deserializer: Optional[Any] = None


class FetchState:
    def __init__(self) -> None:
        self._positions: dict[TopicPartition, int] = {}
        self._paused: set[TopicPartition] = set()
        self._high_watermarks: dict[TopicPartition, int] = {}

    def set_position(self, tp: TopicPartition, offset: int) -> None:
        self._positions[tp] = offset

    def get_position(self, tp: TopicPartition) -> Optional[int]:
        return self._positions.get(tp)

    def advance(self, tp: TopicPartition) -> int:
        pos = self._positions.get(tp, 0)
        self._positions[tp] = pos + 1
        return pos

    def pause(self, tp: TopicPartition) -> None:
        self._paused.add(tp)

    def resume(self, tp: TopicPartition) -> None:
        self._paused.discard(tp)

    def is_paused(self, tp: TopicPartition) -> bool:
        return tp in self._paused

    def fetchable_partitions(self) -> list[TopicPartition]:
        return [tp for tp in self._positions if tp not in self._paused]

    def set_high_watermark(self, tp: TopicPartition, hwm: int) -> None:
        self._high_watermarks[tp] = hwm

    def get_high_watermark(self, tp: TopicPartition) -> Optional[int]:
        return self._high_watermarks.get(tp)

    def lag(self, tp: TopicPartition) -> Optional[int]:
        pos = self._positions.get(tp)
        hwm = self._high_watermarks.get(tp)
        if pos is None or hwm is None:
            return None
        return max(0, hwm - pos)

    def remove(self, tp: TopicPartition) -> None:
        self._positions.pop(tp, None)
        self._paused.discard(tp)
        self._high_watermarks.pop(tp, None)

    def clear(self) -> None:
        self._positions.clear()
        self._paused.clear()
        self._high_watermarks.clear()


class BrokerFetchConnection:
    def __init__(self, host: str, port: int, config: ConsumerConfig):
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
                raise ConnectionError("Not connected")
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


class NexusConsumer:
    def __init__(self, config: Optional[ConsumerConfig] = None):
        self._config = config or ConsumerConfig()
        self._offset_manager = OffsetManager(
            group_id=self._config.group_id,
            auto_commit=self._config.auto_commit,
            auto_commit_interval_ms=self._config.auto_commit_interval_ms,
            reset_policy=self._config.offset_reset,
        )
        self._group = ConsumerGroup(
            group_id=self._config.group_id,
            session_timeout_ms=self._config.session_timeout_ms,
            heartbeat_interval_ms=self._config.heartbeat_interval_ms,
        )
        self._rebalancer = CooperativeRebalancer(self._config.assignment_strategy)
        self._fetch_state = FetchState()
        self._connection: Optional[BrokerFetchConnection] = None
        self._subscribed_topics: list[str] = []
        self._assigned_partitions: list[TopicPartition] = []
        self._closed = False
        self._last_poll_ms: int = 0
        self._key_deserializer = self._config.key_deserializer
        self._value_deserializer = self._config.value_deserializer
        self._host: Optional[str] = None
        self._port: Optional[int] = None

    @property
    def subscription(self) -> list[str]:
        return list(self._subscribed_topics)

    @property
    def assignment(self) -> list[TopicPartition]:
        return list(self._assigned_partitions)

    async def connect(self, broker_address: str) -> None:
        if ":" in broker_address:
            host, port_str = broker_address.rsplit(":", 1)
            self._host = host
            self._port = int(port_str)
        else:
            self._host = broker_address
            self._port = 9092

        self._connection = BrokerFetchConnection(self._host, self._port, self._config)
        await self._connection.connect()

        self._offset_manager.set_connection_factory(self._get_connection)
        self._group.set_coordinator(self._connection)
        self._group.set_rebalance_callback(self._on_rebalance)

    async def _get_connection(self) -> BrokerFetchConnection:
        if self._connection is None or not self._connection.is_connected:
            self._connection = BrokerFetchConnection(self._host, self._port, self._config)
            await self._connection.connect()
        return self._connection

    async def subscribe(self, topics: list[str]) -> None:
        if self._closed:
            raise RuntimeError("Consumer is closed")

        self._subscribed_topics = list(topics)

        if self._connection is not None:
            member_id = await self._group.join(
                client_id=self._config.group_id,
                host=self._host or "localhost",
                topics=topics,
            )

            await self._perform_rebalance()
            self._offset_manager.start_auto_commit()

    async def _perform_rebalance(self) -> None:
        members = [
            MemberSubscription(
                member_id=mid,
                topics=member.subscribed_topics,
            )
            for mid, member in self._group.members.items()
        ]

        topic_partitions = await self._fetch_topic_partitions()

        my_member_id = self._group.my_member_id
        if my_member_id is None:
            return

        new_assignment = await self._rebalancer.perform_rebalance(
            members, topic_partitions, my_member_id,
        )

        old_set = set(self._assigned_partitions)
        new_set = set(new_assignment)

        revoked = list(old_set - new_set)
        if revoked:
            self._offset_manager.on_partitions_revoked(revoked)
            for tp in revoked:
                self._fetch_state.remove(tp)

        assigned = list(new_set - old_set)
        if assigned:
            committed = await self._offset_manager.fetch_committed(assigned)
            for tp in assigned:
                om = committed.get(tp)
                if om is not None:
                    self._fetch_state.set_position(tp, om.offset)
                else:
                    offset = self._offset_manager.resolve_offset(tp, 0, 0)
                    self._fetch_state.set_position(tp, offset)
            self._offset_manager.on_partitions_assigned(assigned)

        self._assigned_partitions = new_assignment

        assignments = {my_member_id: new_assignment}
        await self._group.sync(assignments)

    async def _fetch_topic_partitions(self) -> dict[str, list[int]]:
        result: dict[str, list[int]] = {}

        if self._connection is not None:
            try:
                response = await self._connection.send_frame(FrameType.METADATA, b"")
                result = self._parse_topic_partitions(response.payload)
            except Exception:
                pass

        if not result:
            for topic in self._subscribed_topics:
                result[topic] = [0]

        return result

    def _parse_topic_partitions(self, payload: bytes) -> dict[str, list[int]]:
        result: dict[str, list[int]] = {}
        if len(payload) < 4:
            return result

        try:
            pos = 0
            broker_count = struct.unpack("!I", payload[pos:pos + 4])[0]
            pos += 4

            for _ in range(broker_count):
                pos += 4
                host_len = struct.unpack("!H", payload[pos:pos + 2])[0]
                pos += 2 + host_len + 2

            if pos + 4 > len(payload):
                return result

            topic_count = struct.unpack("!I", payload[pos:pos + 4])[0]
            pos += 4

            for _ in range(topic_count):
                topic_len = struct.unpack("!H", payload[pos:pos + 2])[0]
                pos += 2
                topic_name = payload[pos:pos + topic_len].decode("utf-8")
                pos += topic_len

                part_count = struct.unpack("!I", payload[pos:pos + 4])[0]
                pos += 4

                partitions: list[int] = []
                for _ in range(part_count):
                    pid = struct.unpack("!i", payload[pos:pos + 4])[0]
                    pos += 4
                    pos += 4

                    replica_count = struct.unpack("!I", payload[pos:pos + 4])[0]
                    pos += 4 + 4 * replica_count

                    isr_count = struct.unpack("!I", payload[pos:pos + 4])[0]
                    pos += 4 + 4 * isr_count

                    partitions.append(pid)

                result[topic_name] = partitions
        except (struct.error, IndexError):
            pass

        return result

    async def _on_rebalance(self) -> None:
        await self._perform_rebalance()

    async def poll(self, timeout_ms: int = 1000) -> list[ConsumerRecord]:
        if self._closed:
            raise RuntimeError("Consumer is closed")

        self._last_poll_ms = int(time.time() * 1000)

        fetchable = self._fetch_state.fetchable_partitions()
        if not fetchable:
            await asyncio.sleep(min(timeout_ms, 100) / 1000.0)
            return []

        records: list[ConsumerRecord] = []
        try:
            payload = self._build_fetch_request(fetchable)
            response = await asyncio.wait_for(
                self._connection.send_frame(FrameType.FETCH, payload),
                timeout=timeout_ms / 1000.0,
            )
            records = self._parse_fetch_response(response.payload)
        except asyncio.TimeoutError:
            pass
        except Exception:
            await asyncio.sleep(0.1)

        for record in records:
            tp: TopicPartition = (record.topic, record.partition)
            self._fetch_state.set_position(tp, record.offset + 1)
            self._offset_manager.update_position(tp, record.offset + 1)

            if self._key_deserializer and record.key is not None:
                record.key = self._key_deserializer(record.key)
            if self._value_deserializer:
                record.value = self._value_deserializer(record.value)

        if len(records) > self._config.max_poll_records:
            records = records[:self._config.max_poll_records]

        return records

    def _build_fetch_request(self, partitions: list[TopicPartition]) -> bytes:
        parts: list[bytes] = []
        parts.append(struct.pack(
            "!iII",
            self._config.fetch_max_wait_ms,
            self._config.fetch_min_bytes,
            self._config.fetch_max_bytes,
        ))

        by_topic: dict[str, list[tuple[int, int]]] = defaultdict(list)
        for tp in partitions:
            pos = self._fetch_state.get_position(tp) or 0
            by_topic[tp[0]].append((tp[1], pos))

        parts.append(struct.pack("!I", len(by_topic)))
        for topic, partition_offsets in by_topic.items():
            tb = topic.encode("utf-8")
            parts.append(struct.pack("!H", len(tb)))
            parts.append(tb)
            parts.append(struct.pack("!I", len(partition_offsets)))
            for pid, fetch_offset in partition_offsets:
                parts.append(struct.pack("!iq", pid, fetch_offset))

        return b"".join(parts)

    def _parse_fetch_response(self, payload: bytes) -> list[ConsumerRecord]:
        records: list[ConsumerRecord] = []
        if len(payload) < 4:
            return records

        try:
            pos = 0
            topic_count = struct.unpack("!I", payload[pos:pos + 4])[0]
            pos += 4

            for _ in range(topic_count):
                topic_len = struct.unpack("!H", payload[pos:pos + 2])[0]
                pos += 2
                topic = payload[pos:pos + topic_len].decode("utf-8")
                pos += topic_len

                part_count = struct.unpack("!I", payload[pos:pos + 4])[0]
                pos += 4

                for _ in range(part_count):
                    partition = struct.unpack("!i", payload[pos:pos + 4])[0]
                    pos += 4

                    hwm = struct.unpack("!q", payload[pos:pos + 8])[0]
                    pos += 8
                    self._fetch_state.set_high_watermark((topic, partition), hwm)

                    record_count = struct.unpack("!I", payload[pos:pos + 4])[0]
                    pos += 4

                    for _ in range(record_count):
                        rec_len = struct.unpack("!I", payload[pos:pos + 4])[0]
                        pos += 4
                        record, new_pos = ConsumerRecord.from_payload(payload, pos)
                        records.append(record)
                        pos = new_pos

        except (struct.error, IndexError):
            pass

        return records

    async def commit(
        self,
        offsets: Optional[dict[TopicPartition, int]] = None,
        asynchronous: bool = False,
    ) -> None:
        if offsets is None:
            if asynchronous:
                await self._offset_manager.commit_all_async()
            else:
                positions = {
                    tp: OffsetAndMetadata(offset=self._fetch_state.get_position(tp) or 0)
                    for tp in self._assigned_partitions
                    if self._fetch_state.get_position(tp) is not None
                }
                await self._offset_manager.commit_sync(positions)
        else:
            offset_map = {
                tp: OffsetAndMetadata(offset=off)
                for tp, off in offsets.items()
            }
            if asynchronous:
                await self._offset_manager.commit_async(offset_map)
            else:
                await self._offset_manager.commit_sync(offset_map)

    def pause(self, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            self._fetch_state.pause(tp)

    def resume(self, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            self._fetch_state.resume(tp)

    def paused(self) -> set[TopicPartition]:
        return {tp for tp in self._assigned_partitions if self._fetch_state.is_paused(tp)}

    def position(self, tp: TopicPartition) -> Optional[int]:
        return self._fetch_state.get_position(tp)

    def committed(self, tp: TopicPartition) -> Optional[OffsetAndMetadata]:
        return self._offset_manager.get_committed(tp)

    def lag(self, tp: TopicPartition) -> Optional[int]:
        return self._fetch_state.lag(tp)

    async def seek(self, tp: TopicPartition, offset: int) -> None:
        self._fetch_state.set_position(tp, offset)

    async def seek_to_beginning(self, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            self._fetch_state.set_position(tp, 0)

    async def seek_to_end(self, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            hwm = self._fetch_state.get_high_watermark(tp)
            if hwm is not None:
                self._fetch_state.set_position(tp, hwm)

    async def close(self) -> None:
        self._closed = True

        try:
            if self._config.auto_commit:
                positions = {
                    tp: OffsetAndMetadata(offset=self._fetch_state.get_position(tp) or 0)
                    for tp in self._assigned_partitions
                    if self._fetch_state.get_position(tp) is not None
                }
                if positions:
                    await self._offset_manager.commit_sync(positions)
        except Exception:
            pass

        await self._offset_manager.close()

        try:
            await self._group.leave()
        except Exception:
            pass

        if self._connection is not None:
            await self._connection.close()

        self._fetch_state.clear()
        self._assigned_partitions.clear()
        self._subscribed_topics.clear()

    @property
    def metrics(self) -> dict[str, Any]:
        lags: dict[str, Optional[int]] = {}
        for tp in self._assigned_partitions:
            lags[f"{tp[0]}-{tp[1]}"] = self._fetch_state.lag(tp)

        return {
            "group_id": self._config.group_id,
            "subscribed_topics": self._subscribed_topics,
            "assigned_partitions": len(self._assigned_partitions),
            "group_state": self._group.state.value,
            "generation_id": self._group.generation_id,
            "lags": lags,
        }
