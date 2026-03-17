import struct
import time
import asyncio
from dataclasses import dataclass, field
from typing import Optional, Callable, Awaitable
from collections import defaultdict


@dataclass
class ProducerRecord:
    topic: str
    key: Optional[bytes]
    value: bytes
    headers: dict[str, bytes] = field(default_factory=dict)
    partition: Optional[int] = None
    timestamp_ms: Optional[int] = None

    def __post_init__(self) -> None:
        if self.timestamp_ms is None:
            self.timestamp_ms = int(time.time() * 1000)

    @property
    def size_bytes(self) -> int:
        key_size = len(self.key) if self.key else 0
        headers_size = sum(len(k) + len(v) for k, v in self.headers.items())
        return key_size + len(self.value) + headers_size + 24

    def serialize(self) -> bytes:
        parts: list[bytes] = []
        parts.append(struct.pack("!q", self.timestamp_ms))

        if self.key is not None:
            parts.append(struct.pack("!i", len(self.key)))
            parts.append(self.key)
        else:
            parts.append(struct.pack("!i", -1))

        parts.append(struct.pack("!I", len(self.value)))
        parts.append(self.value)

        parts.append(struct.pack("!H", len(self.headers)))
        for hk, hv in self.headers.items():
            hk_bytes = hk.encode("utf-8")
            parts.append(struct.pack("!H", len(hk_bytes)))
            parts.append(hk_bytes)
            parts.append(struct.pack("!I", len(hv)))
            parts.append(hv)

        return b"".join(parts)

    @classmethod
    def deserialize(cls, data: bytes, offset: int = 0) -> tuple["ProducerRecord", int]:
        pos = offset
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
            topic="",
            key=key,
            value=value,
            headers=headers,
            timestamp_ms=timestamp_ms,
        )
        return record, pos


@dataclass
class ProducerBatch:
    topic: str
    partition: int
    created_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    records: list[ProducerRecord] = field(default_factory=list)
    _size_bytes: int = field(default=0, init=False, repr=False)
    _futures: list[asyncio.Future] = field(default_factory=list, init=False, repr=False)

    @property
    def record_count(self) -> int:
        return len(self.records)

    @property
    def size_bytes(self) -> int:
        return self._size_bytes

    @property
    def age_ms(self) -> int:
        return int(time.time() * 1000) - self.created_ms

    def try_append(self, record: ProducerRecord, max_batch_bytes: int) -> Optional[asyncio.Future]:
        record_size = record.size_bytes
        if self._size_bytes + record_size > max_batch_bytes and self.record_count > 0:
            return None
        self.records.append(record)
        self._size_bytes += record_size
        future: asyncio.Future = asyncio.get_event_loop().create_future()
        self._futures.append(future)
        return future

    def complete(self, base_offset: int) -> None:
        for i, fut in enumerate(self._futures):
            if not fut.done():
                fut.set_result(base_offset + i)

    def fail(self, exception: Exception) -> None:
        for fut in self._futures:
            if not fut.done():
                fut.set_exception(exception)

    def serialize(self) -> bytes:
        parts: list[bytes] = []
        topic_bytes = self.topic.encode("utf-8")
        parts.append(struct.pack("!H", len(topic_bytes)))
        parts.append(topic_bytes)
        parts.append(struct.pack("!iI", self.partition, self.record_count))

        for record in self.records:
            rec_data = record.serialize()
            parts.append(struct.pack("!I", len(rec_data)))
            parts.append(rec_data)

        return b"".join(parts)

    @classmethod
    def deserialize(cls, data: bytes, offset: int = 0) -> tuple["ProducerBatch", int]:
        pos = offset
        topic_len = struct.unpack("!H", data[pos:pos + 2])[0]
        pos += 2
        topic = data[pos:pos + topic_len].decode("utf-8")
        pos += topic_len

        partition, count = struct.unpack("!iI", data[pos:pos + 8])
        pos += 8

        batch = cls(topic=topic, partition=partition)
        for _ in range(count):
            rec_len = struct.unpack("!I", data[pos:pos + 4])[0]
            pos += 4
            record, new_pos = ProducerRecord.deserialize(data, pos)
            record.topic = topic
            record.partition = partition
            batch.records.append(record)
            batch._size_bytes += record.size_bytes
            pos = new_pos

        return batch, pos


TopicPartition = tuple[str, int]


class RecordBatcher:
    def __init__(
        self,
        batch_size: int = 16384,
        linger_ms: int = 5,
        max_batch_bytes: int = 1048576,
        memory_limit: int = 33554432,
    ):
        self._batch_size = batch_size
        self._linger_ms = linger_ms
        self._max_batch_bytes = max_batch_bytes
        self._memory_limit = memory_limit
        self._batches: dict[TopicPartition, ProducerBatch] = {}
        self._total_memory: int = 0
        self._closed = False
        self._drain_lock = asyncio.Lock()

    @property
    def total_memory(self) -> int:
        return self._total_memory

    @property
    def memory_available(self) -> int:
        return max(0, self._memory_limit - self._total_memory)

    def append(
        self, topic: str, partition: int, record: ProducerRecord
    ) -> Optional[asyncio.Future]:
        if self._closed:
            raise RuntimeError("Batcher is closed")

        record_size = record.size_bytes
        if self._total_memory + record_size > self._memory_limit:
            return None

        tp: TopicPartition = (topic, partition)
        batch = self._batches.get(tp)

        if batch is not None:
            future = batch.try_append(record, self._max_batch_bytes)
            if future is not None:
                self._total_memory += record_size
                return future

        new_batch = ProducerBatch(topic=topic, partition=partition)
        future = new_batch.try_append(record, self._max_batch_bytes)
        if future is None:
            raise ValueError("Record too large for any batch")
        self._batches[tp] = new_batch
        self._total_memory += record_size
        return future

    def drain_ready(self) -> list[ProducerBatch]:
        now_ms = int(time.time() * 1000)
        ready: list[ProducerBatch] = []
        to_remove: list[TopicPartition] = []

        for tp, batch in self._batches.items():
            size_ready = batch.size_bytes >= self._batch_size
            time_ready = batch.age_ms >= self._linger_ms
            if size_ready or time_ready or self._closed:
                ready.append(batch)
                to_remove.append(tp)

        for tp in to_remove:
            removed = self._batches.pop(tp)
            self._total_memory -= removed.size_bytes

        return ready

    def drain_all(self) -> list[ProducerBatch]:
        all_batches = list(self._batches.values())
        for batch in all_batches:
            self._total_memory -= batch.size_bytes
        self._batches.clear()
        return all_batches

    def has_pending(self) -> bool:
        return len(self._batches) > 0

    def pending_count(self) -> int:
        return sum(b.record_count for b in self._batches.values())

    def close(self) -> None:
        self._closed = True

    def abort(self, exception: Exception) -> None:
        self._closed = True
        for batch in self._batches.values():
            batch.fail(exception)
        self._batches.clear()
        self._total_memory = 0
