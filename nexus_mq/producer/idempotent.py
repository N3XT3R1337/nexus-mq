import asyncio
import struct
import time
import json
from dataclasses import dataclass, field
from typing import Optional, Any
from collections import defaultdict
from pathlib import Path

from nexus_mq.protocol.frames import (
    Frame,
    FrameType,
    FrameFlags,
    FrameEncoder,
    FrameDecoder,
)
from nexus_mq.producer.client import NexusProducer, RecordMetadata, ProducerConfig


TopicPartition = tuple[str, int]


@dataclass
class InFlightRequest:
    sequence_number: int
    topic: str
    partition: int
    timestamp_ms: int
    correlation_id: int
    completed: bool = False
    error: Optional[Exception] = None


@dataclass
class SequenceState:
    next_sequence: int = 0
    last_acked_sequence: int = -1

    def allocate(self) -> int:
        seq = self.next_sequence
        self.next_sequence += 1
        return seq

    def acknowledge(self, sequence: int) -> bool:
        if sequence <= self.last_acked_sequence:
            return False
        self.last_acked_sequence = sequence
        return True


class SequencePersistence:
    def __init__(self, path: Optional[str] = None):
        self._path = Path(path) if path else None
        self._states: dict[TopicPartition, SequenceState] = {}

    def get_state(self, tp: TopicPartition) -> SequenceState:
        if tp not in self._states:
            self._states[tp] = SequenceState()
        return self._states[tp]

    def save(self) -> None:
        if self._path is None:
            return
        data: dict[str, Any] = {}
        for (topic, partition), state in self._states.items():
            key = f"{topic}:{partition}"
            data[key] = {
                "next_sequence": state.next_sequence,
                "last_acked_sequence": state.last_acked_sequence,
            }
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(json.dumps(data))

    def load(self) -> None:
        if self._path is None or not self._path.exists():
            return
        raw = json.loads(self._path.read_text())
        for key, vals in raw.items():
            topic, partition_str = key.rsplit(":", 1)
            tp: TopicPartition = (topic, int(partition_str))
            state = SequenceState(
                next_sequence=vals["next_sequence"],
                last_acked_sequence=vals["last_acked_sequence"],
            )
            self._states[tp] = state

    def reset(self, tp: TopicPartition) -> None:
        self._states[tp] = SequenceState()

    def reset_all(self) -> None:
        self._states.clear()


class IdempotentProducer:
    def __init__(
        self,
        producer: NexusProducer,
        persistence_path: Optional[str] = None,
        max_in_flight: int = 5,
    ):
        self._producer = producer
        self._producer_id: Optional[int] = None
        self._producer_epoch: int = 0
        self._persistence = SequencePersistence(persistence_path)
        self._max_in_flight = max_in_flight
        self._in_flight: dict[TopicPartition, list[InFlightRequest]] = defaultdict(list)
        self._in_flight_semaphores: dict[TopicPartition, asyncio.Semaphore] = {}
        self._lock = asyncio.Lock()
        self._initialized = False

    @property
    def producer_id(self) -> Optional[int]:
        return self._producer_id

    @property
    def producer_epoch(self) -> int:
        return self._producer_epoch

    async def initialize(self) -> None:
        self._persistence.load()
        self._producer_id = await self._request_producer_id()
        self._initialized = True

    async def _request_producer_id(self) -> int:
        try:
            conn = await self._producer._pool.get_connection(
                self._producer._bootstrap_host,
                self._producer._bootstrap_port,
            )
            payload = struct.pack("!H", self._producer_epoch)
            response = await conn.send_frame(
                FrameType.PRODUCE, payload,
                FrameFlags.IDEMPOTENT,
            )
            if len(response.payload) >= 8:
                pid = struct.unpack("!q", response.payload[:8])[0]
                return pid
        except Exception:
            pass
        return int(time.time() * 1000) & 0x7FFFFFFFFFFFFFFF

    async def send(
        self,
        topic: str,
        key: Optional[bytes],
        value: bytes,
        headers: Optional[dict[str, bytes]] = None,
    ) -> RecordMetadata:
        if not self._initialized:
            await self.initialize()

        if isinstance(key, str):
            key = key.encode("utf-8")
        if isinstance(value, str):
            value = value.encode("utf-8")

        partition = self._producer._selector.select_partition(
            topic, key,
            self._get_partition_count(topic),
        )
        tp: TopicPartition = (topic, partition)

        semaphore = self._get_semaphore(tp)
        await semaphore.acquire()

        try:
            state = self._persistence.get_state(tp)
            seq = state.allocate()

            idempotent_headers = dict(headers or {})
            idempotent_headers["__producer_id"] = struct.pack("!q", self._producer_id)
            idempotent_headers["__sequence"] = struct.pack("!q", seq)
            idempotent_headers["__epoch"] = struct.pack("!H", self._producer_epoch)

            request = InFlightRequest(
                sequence_number=seq,
                topic=topic,
                partition=partition,
                timestamp_ms=int(time.time() * 1000),
                correlation_id=0,
            )
            self._in_flight[tp].append(request)

            try:
                metadata = await self._producer.send(
                    topic, key, value, idempotent_headers,
                )
                state.acknowledge(seq)
                request.completed = True
                self._persistence.save()
                return metadata
            except Exception as e:
                request.error = e
                raise
            finally:
                self._in_flight[tp] = [
                    r for r in self._in_flight[tp]
                    if not r.completed and r.error is None
                ]
        finally:
            semaphore.release()

    def _get_semaphore(self, tp: TopicPartition) -> asyncio.Semaphore:
        if tp not in self._in_flight_semaphores:
            self._in_flight_semaphores[tp] = asyncio.Semaphore(self._max_in_flight)
        return self._in_flight_semaphores[tp]

    def _get_partition_count(self, topic: str) -> int:
        meta = self._producer._topic_metadata.get(topic)
        if meta:
            return meta.partition_count
        return 1

    def get_in_flight_count(self, tp: TopicPartition) -> int:
        return len(self._in_flight.get(tp, []))

    def get_total_in_flight(self) -> int:
        return sum(len(reqs) for reqs in self._in_flight.values())

    async def close(self) -> None:
        self._persistence.save()
        await self._producer.close()


class ExactlyOnceSemantics:
    def __init__(
        self,
        producer: IdempotentProducer,
        transactional_id: str,
    ):
        self._producer = producer
        self._transactional_id = transactional_id
        self._transaction_active = False
        self._transaction_start_ms: Optional[int] = None
        self._offsets_to_commit: dict[TopicPartition, int] = {}
        self._sent_records: list[RecordMetadata] = []
        self._lock = asyncio.Lock()

    @property
    def transactional_id(self) -> str:
        return self._transactional_id

    @property
    def is_transaction_active(self) -> bool:
        return self._transaction_active

    async def begin_transaction(self) -> None:
        async with self._lock:
            if self._transaction_active:
                raise RuntimeError("Transaction already active")
            self._transaction_active = True
            self._transaction_start_ms = int(time.time() * 1000)
            self._offsets_to_commit.clear()
            self._sent_records.clear()

    async def send(
        self,
        topic: str,
        key: Optional[bytes],
        value: bytes,
        headers: Optional[dict[str, bytes]] = None,
    ) -> RecordMetadata:
        if not self._transaction_active:
            raise RuntimeError("No active transaction")

        tx_headers = dict(headers or {})
        tx_headers["__txn_id"] = self._transactional_id.encode("utf-8")

        metadata = await self._producer.send(topic, key, value, tx_headers)
        self._sent_records.append(metadata)
        return metadata

    def add_offsets_to_transaction(
        self, topic: str, partition: int, offset: int
    ) -> None:
        if not self._transaction_active:
            raise RuntimeError("No active transaction")
        self._offsets_to_commit[(topic, partition)] = offset

    async def commit_transaction(self) -> None:
        async with self._lock:
            if not self._transaction_active:
                raise RuntimeError("No active transaction")

            try:
                if self._offsets_to_commit:
                    await self._commit_offsets()
                await self._send_end_transaction_marker(committed=True)
            finally:
                self._transaction_active = False
                self._transaction_start_ms = None

    async def abort_transaction(self) -> None:
        async with self._lock:
            if not self._transaction_active:
                raise RuntimeError("No active transaction")

            try:
                await self._send_end_transaction_marker(committed=False)
            finally:
                self._transaction_active = False
                self._transaction_start_ms = None
                self._offsets_to_commit.clear()
                self._sent_records.clear()

    async def _commit_offsets(self) -> None:
        parts: list[bytes] = []
        txn_bytes = self._transactional_id.encode("utf-8")
        parts.append(struct.pack("!H", len(txn_bytes)))
        parts.append(txn_bytes)
        parts.append(struct.pack("!I", len(self._offsets_to_commit)))

        for (topic, partition), offset in self._offsets_to_commit.items():
            topic_bytes = topic.encode("utf-8")
            parts.append(struct.pack("!H", len(topic_bytes)))
            parts.append(topic_bytes)
            parts.append(struct.pack("!iq", partition, offset))

        payload = b"".join(parts)
        try:
            conn = await self._producer._producer._pool.get_connection(
                self._producer._producer._bootstrap_host,
                self._producer._producer._bootstrap_port,
            )
            await conn.send_frame(FrameType.OFFSET_COMMIT, payload)
        except Exception:
            raise RuntimeError("Failed to commit transactional offsets")

    async def _send_end_transaction_marker(self, committed: bool) -> None:
        txn_bytes = self._transactional_id.encode("utf-8")
        payload = struct.pack("!H", len(txn_bytes)) + txn_bytes
        payload += struct.pack("!?q", committed, self._producer._producer_id or 0)

        try:
            conn = await self._producer._producer._pool.get_connection(
                self._producer._producer._bootstrap_host,
                self._producer._producer._bootstrap_port,
            )
            await conn.send_frame(FrameType.PRODUCE, payload, FrameFlags.IDEMPOTENT)
        except Exception:
            if committed:
                raise RuntimeError("Failed to commit transaction")

    @property
    def transaction_duration_ms(self) -> Optional[int]:
        if self._transaction_start_ms is None:
            return None
        return int(time.time() * 1000) - self._transaction_start_ms

    async def close(self) -> None:
        if self._transaction_active:
            await self.abort_transaction()
        await self._producer.close()
