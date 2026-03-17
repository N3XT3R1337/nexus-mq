import asyncio
import hashlib
import struct
import time
from enum import Enum
from dataclasses import dataclass, field
from typing import Optional, Any, Callable, Awaitable
from collections import OrderedDict

from nexus_mq.protocol.frames import FrameType, FrameFlags


TopicPartition = tuple[str, int]


class DeliveryGuarantee(Enum):
    AT_MOST_ONCE = "at_most_once"
    AT_LEAST_ONCE = "at_least_once"
    EXACTLY_ONCE = "exactly_once"


@dataclass
class InFlightMessage:
    topic: str
    partition: int
    offset: int
    key: Optional[bytes]
    value: bytes
    timestamp_ms: int
    received_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    acknowledged: bool = False
    delivery_count: int = 1
    message_id: str = ""

    def __post_init__(self) -> None:
        if not self.message_id:
            raw = f"{self.topic}:{self.partition}:{self.offset}".encode("utf-8")
            self.message_id = hashlib.sha256(raw).hexdigest()[:16]

    @property
    def age_ms(self) -> int:
        return int(time.time() * 1000) - self.received_ms


class DeliveryTracker:
    def __init__(self, max_in_flight: int = 1000, ack_timeout_ms: int = 30000):
        self._max_in_flight = max_in_flight
        self._ack_timeout_ms = ack_timeout_ms
        self._in_flight: dict[str, InFlightMessage] = OrderedDict()
        self._total_delivered: int = 0
        self._total_acknowledged: int = 0
        self._total_expired: int = 0
        self._lock = asyncio.Lock()

    @property
    def in_flight_count(self) -> int:
        return len(self._in_flight)

    @property
    def is_full(self) -> bool:
        return len(self._in_flight) >= self._max_in_flight

    @property
    def total_delivered(self) -> int:
        return self._total_delivered

    @property
    def total_acknowledged(self) -> int:
        return self._total_acknowledged

    async def track(self, message: InFlightMessage) -> bool:
        async with self._lock:
            if self.is_full:
                return False
            self._in_flight[message.message_id] = message
            self._total_delivered += 1
            return True

    async def acknowledge(self, message_id: str) -> bool:
        async with self._lock:
            msg = self._in_flight.get(message_id)
            if msg is None:
                return False
            msg.acknowledged = True
            del self._in_flight[message_id]
            self._total_acknowledged += 1
            return True

    async def acknowledge_up_to(self, topic: str, partition: int, offset: int) -> int:
        async with self._lock:
            to_remove: list[str] = []
            for mid, msg in self._in_flight.items():
                if msg.topic == topic and msg.partition == partition and msg.offset <= offset:
                    to_remove.append(mid)

            for mid in to_remove:
                del self._in_flight[mid]
                self._total_acknowledged += 1

            return len(to_remove)

    async def expire_old(self) -> list[InFlightMessage]:
        async with self._lock:
            now = int(time.time() * 1000)
            expired: list[InFlightMessage] = []
            to_remove: list[str] = []

            for mid, msg in self._in_flight.items():
                if now - msg.received_ms > self._ack_timeout_ms:
                    expired.append(msg)
                    to_remove.append(mid)

            for mid in to_remove:
                del self._in_flight[mid]
                self._total_expired += 1

            return expired

    async def get_unacknowledged(self) -> list[InFlightMessage]:
        async with self._lock:
            return [msg for msg in self._in_flight.values() if not msg.acknowledged]

    async def clear(self) -> None:
        async with self._lock:
            self._in_flight.clear()

    @property
    def metrics(self) -> dict[str, int]:
        return {
            "in_flight": self.in_flight_count,
            "total_delivered": self._total_delivered,
            "total_acknowledged": self._total_acknowledged,
            "total_expired": self._total_expired,
        }


class MessageDeduplicator:
    def __init__(self, capacity: int = 100000):
        self._capacity = capacity
        self._seen: OrderedDict[str, int] = OrderedDict()

    def is_duplicate(self, message_id: str) -> bool:
        if message_id in self._seen:
            self._seen[message_id] += 1
            self._seen.move_to_end(message_id)
            return True
        return False

    def mark_seen(self, message_id: str) -> None:
        if message_id in self._seen:
            self._seen.move_to_end(message_id)
            return
        self._seen[message_id] = 1
        while len(self._seen) > self._capacity:
            self._seen.popitem(last=False)

    def clear(self) -> None:
        self._seen.clear()

    @property
    def size(self) -> int:
        return len(self._seen)


class AtLeastOnceDelivery:
    def __init__(
        self,
        offset_manager: Any,
        tracker: Optional[DeliveryTracker] = None,
    ):
        self._offset_manager = offset_manager
        self._tracker = tracker or DeliveryTracker()
        self._processing: dict[str, InFlightMessage] = {}

    @property
    def guarantee(self) -> DeliveryGuarantee:
        return DeliveryGuarantee.AT_LEAST_ONCE

    async def on_receive(
        self, topic: str, partition: int, offset: int,
        key: Optional[bytes], value: bytes, timestamp_ms: int,
    ) -> InFlightMessage:
        msg = InFlightMessage(
            topic=topic, partition=partition, offset=offset,
            key=key, value=value, timestamp_ms=timestamp_ms,
        )
        await self._tracker.track(msg)
        self._processing[msg.message_id] = msg
        return msg

    async def on_process_complete(self, message_id: str) -> None:
        msg = self._processing.pop(message_id, None)
        if msg is None:
            return

        await self._tracker.acknowledge(message_id)

        tp: TopicPartition = (msg.topic, msg.partition)
        self._offset_manager.update_position(tp, msg.offset + 1)

    async def on_process_failed(self, message_id: str) -> Optional[InFlightMessage]:
        msg = self._processing.get(message_id)
        if msg is not None:
            msg.delivery_count += 1
        return msg

    async def flush_committed(self) -> None:
        await self._offset_manager.commit_all_async()

    @property
    def pending_count(self) -> int:
        return len(self._processing)


class ExactlyOnceDelivery:
    def __init__(
        self,
        offset_manager: Any,
        producer: Any,
        tracker: Optional[DeliveryTracker] = None,
    ):
        self._offset_manager = offset_manager
        self._producer = producer
        self._tracker = tracker or DeliveryTracker()
        self._deduplicator = MessageDeduplicator()
        self._processing: dict[str, InFlightMessage] = {}
        self._transaction_active = False

    @property
    def guarantee(self) -> DeliveryGuarantee:
        return DeliveryGuarantee.EXACTLY_ONCE

    async def on_receive(
        self, topic: str, partition: int, offset: int,
        key: Optional[bytes], value: bytes, timestamp_ms: int,
    ) -> Optional[InFlightMessage]:
        msg = InFlightMessage(
            topic=topic, partition=partition, offset=offset,
            key=key, value=value, timestamp_ms=timestamp_ms,
        )

        if self._deduplicator.is_duplicate(msg.message_id):
            return None

        self._deduplicator.mark_seen(msg.message_id)
        await self._tracker.track(msg)
        self._processing[msg.message_id] = msg
        return msg

    async def begin_transform_produce(self) -> None:
        if hasattr(self._producer, "begin_transaction"):
            await self._producer.begin_transaction()
        self._transaction_active = True

    async def transform_produce(
        self,
        source_message_id: str,
        output_topic: str,
        output_key: Optional[bytes],
        output_value: bytes,
        output_headers: Optional[dict[str, bytes]] = None,
    ) -> Any:
        if not self._transaction_active:
            raise RuntimeError("No active transaction for transform-produce")

        msg = self._processing.get(source_message_id)
        if msg is None:
            raise ValueError(f"Unknown source message: {source_message_id}")

        headers = dict(output_headers or {})
        headers["__source_topic"] = msg.topic.encode("utf-8")
        headers["__source_partition"] = struct.pack("!i", msg.partition)
        headers["__source_offset"] = struct.pack("!q", msg.offset)

        if hasattr(self._producer, "send"):
            return await self._producer.send(
                output_topic, output_key, output_value, headers,
            )
        return None

    async def commit_transform_produce(self, source_message_id: str) -> None:
        msg = self._processing.pop(source_message_id, None)
        if msg is None:
            return

        if hasattr(self._producer, "add_offsets_to_transaction"):
            self._producer.add_offsets_to_transaction(
                msg.topic, msg.partition, msg.offset + 1,
            )

        if hasattr(self._producer, "commit_transaction"):
            await self._producer.commit_transaction()

        self._transaction_active = False
        await self._tracker.acknowledge(msg.message_id)

        tp: TopicPartition = (msg.topic, msg.partition)
        self._offset_manager.update_position(tp, msg.offset + 1)

    async def abort_transform_produce(self) -> None:
        if hasattr(self._producer, "abort_transaction"):
            await self._producer.abort_transaction()
        self._transaction_active = False

    async def on_process_complete(self, message_id: str) -> None:
        msg = self._processing.pop(message_id, None)
        if msg is None:
            return

        await self._tracker.acknowledge(message_id)
        tp: TopicPartition = (msg.topic, msg.partition)
        self._offset_manager.update_position(tp, msg.offset + 1)

    @property
    def pending_count(self) -> int:
        return len(self._processing)

    @property
    def deduplicator_size(self) -> int:
        return self._deduplicator.size
