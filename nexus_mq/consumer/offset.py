import asyncio
import struct
import time
from enum import Enum
from dataclasses import dataclass, field
from typing import Optional, Any
from collections import defaultdict

from nexus_mq.protocol.frames import (
    Frame,
    FrameType,
    FrameFlags,
    FrameEncoder,
    FrameDecoder,
)


TopicPartition = tuple[str, int]


class OffsetResetPolicy(Enum):
    EARLIEST = "earliest"
    LATEST = "latest"
    NONE = "none"


@dataclass
class OffsetAndMetadata:
    offset: int
    metadata: str = ""
    leader_epoch: int = -1
    committed_ms: int = field(default_factory=lambda: int(time.time() * 1000))

    def serialize(self) -> bytes:
        meta_bytes = self.metadata.encode("utf-8")
        return struct.pack(
            "!qiH", self.offset, self.leader_epoch, len(meta_bytes)
        ) + meta_bytes

    @classmethod
    def deserialize(cls, data: bytes, pos: int = 0) -> tuple["OffsetAndMetadata", int]:
        offset, leader_epoch, meta_len = struct.unpack("!qiH", data[pos:pos + 14])
        pos += 14
        metadata = data[pos:pos + meta_len].decode("utf-8")
        pos += meta_len
        return cls(offset=offset, metadata=metadata, leader_epoch=leader_epoch), pos


class OffsetStore:
    def __init__(self) -> None:
        self._committed: dict[TopicPartition, OffsetAndMetadata] = {}
        self._position: dict[TopicPartition, int] = {}

    def get_committed(self, tp: TopicPartition) -> Optional[OffsetAndMetadata]:
        return self._committed.get(tp)

    def set_committed(self, tp: TopicPartition, offset_meta: OffsetAndMetadata) -> None:
        self._committed[tp] = offset_meta

    def get_position(self, tp: TopicPartition) -> Optional[int]:
        return self._position.get(tp)

    def set_position(self, tp: TopicPartition, offset: int) -> None:
        self._position[tp] = offset

    def advance_position(self, tp: TopicPartition) -> int:
        current = self._position.get(tp, 0)
        self._position[tp] = current + 1
        return current

    def remove(self, tp: TopicPartition) -> None:
        self._committed.pop(tp, None)
        self._position.pop(tp, None)

    def clear(self) -> None:
        self._committed.clear()
        self._position.clear()

    @property
    def all_committed(self) -> dict[TopicPartition, OffsetAndMetadata]:
        return dict(self._committed)

    @property
    def all_positions(self) -> dict[TopicPartition, int]:
        return dict(self._position)


class OffsetManager:
    CONSUMER_OFFSETS_TOPIC = "__consumer_offsets"

    def __init__(
        self,
        group_id: str,
        auto_commit: bool = True,
        auto_commit_interval_ms: int = 5000,
        reset_policy: OffsetResetPolicy = OffsetResetPolicy.LATEST,
    ):
        self._group_id = group_id
        self._auto_commit = auto_commit
        self._auto_commit_interval_ms = auto_commit_interval_ms
        self._reset_policy = reset_policy
        self._store = OffsetStore()
        self._auto_commit_task: Optional[asyncio.Task] = None
        self._connection_factory: Optional[Any] = None
        self._pending_commits: dict[TopicPartition, OffsetAndMetadata] = {}
        self._commit_lock = asyncio.Lock()
        self._closed = False
        self._last_commit_ms: int = 0

    @property
    def group_id(self) -> str:
        return self._group_id

    @property
    def reset_policy(self) -> OffsetResetPolicy:
        return self._reset_policy

    def set_connection_factory(self, factory: Any) -> None:
        self._connection_factory = factory

    def start_auto_commit(self) -> None:
        if self._auto_commit and self._auto_commit_task is None:
            self._auto_commit_task = asyncio.create_task(self._auto_commit_loop())

    def stop_auto_commit(self) -> None:
        if self._auto_commit_task is not None:
            self._auto_commit_task.cancel()
            self._auto_commit_task = None

    async def _auto_commit_loop(self) -> None:
        try:
            while not self._closed:
                await asyncio.sleep(self._auto_commit_interval_ms / 1000.0)
                try:
                    await self.commit_all_async()
                except Exception:
                    pass
        except asyncio.CancelledError:
            pass

    def update_position(self, tp: TopicPartition, offset: int) -> None:
        self._store.set_position(tp, offset)

    def get_position(self, tp: TopicPartition) -> Optional[int]:
        return self._store.get_position(tp)

    def get_committed(self, tp: TopicPartition) -> Optional[OffsetAndMetadata]:
        return self._store.get_committed(tp)

    async def fetch_committed(
        self, partitions: list[TopicPartition]
    ) -> dict[TopicPartition, OffsetAndMetadata]:
        if self._connection_factory is None:
            return {}

        try:
            conn = await self._connection_factory()
            payload = self._build_fetch_offsets_payload(partitions)
            response = await conn.send_frame(FrameType.OFFSET_FETCH, payload)
            return self._parse_fetch_offsets_response(response.payload, partitions)
        except Exception:
            return {}

    def _build_fetch_offsets_payload(
        self, partitions: list[TopicPartition]
    ) -> bytes:
        parts: list[bytes] = []
        group_bytes = self._group_id.encode("utf-8")
        parts.append(struct.pack("!H", len(group_bytes)))
        parts.append(group_bytes)

        by_topic: dict[str, list[int]] = defaultdict(list)
        for topic, partition in partitions:
            by_topic[topic].append(partition)

        parts.append(struct.pack("!I", len(by_topic)))
        for topic, pids in by_topic.items():
            topic_bytes = topic.encode("utf-8")
            parts.append(struct.pack("!H", len(topic_bytes)))
            parts.append(topic_bytes)
            parts.append(struct.pack("!I", len(pids)))
            for pid in pids:
                parts.append(struct.pack("!i", pid))

        return b"".join(parts)

    def _parse_fetch_offsets_response(
        self, payload: bytes, partitions: list[TopicPartition]
    ) -> dict[TopicPartition, OffsetAndMetadata]:
        result: dict[TopicPartition, OffsetAndMetadata] = {}
        if len(payload) < 4:
            return result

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
                    pid = struct.unpack("!i", payload[pos:pos + 4])[0]
                    pos += 4
                    om, pos = OffsetAndMetadata.deserialize(payload, pos)
                    tp: TopicPartition = (topic, pid)
                    result[tp] = om
                    self._store.set_committed(tp, om)
        except (struct.error, IndexError):
            pass

        return result

    async def commit_sync(
        self, offsets: dict[TopicPartition, OffsetAndMetadata]
    ) -> None:
        async with self._commit_lock:
            await self._do_commit(offsets)
            for tp, om in offsets.items():
                self._store.set_committed(tp, om)
            self._last_commit_ms = int(time.time() * 1000)

    async def commit_async(
        self, offsets: dict[TopicPartition, OffsetAndMetadata]
    ) -> None:
        for tp, om in offsets.items():
            self._pending_commits[tp] = om
        asyncio.create_task(self._flush_pending_commits())

    async def commit_all_async(self) -> None:
        positions = self._store.all_positions
        if not positions:
            return

        offsets: dict[TopicPartition, OffsetAndMetadata] = {}
        for tp, pos in positions.items():
            offsets[tp] = OffsetAndMetadata(offset=pos, metadata="")

        await self.commit_async(offsets)

    async def _flush_pending_commits(self) -> None:
        async with self._commit_lock:
            if not self._pending_commits:
                return
            commits = dict(self._pending_commits)
            self._pending_commits.clear()
            try:
                await self._do_commit(commits)
                for tp, om in commits.items():
                    self._store.set_committed(tp, om)
                self._last_commit_ms = int(time.time() * 1000)
            except Exception:
                pass

    async def _do_commit(
        self, offsets: dict[TopicPartition, OffsetAndMetadata]
    ) -> None:
        if self._connection_factory is None:
            return

        parts: list[bytes] = []
        group_bytes = self._group_id.encode("utf-8")
        parts.append(struct.pack("!H", len(group_bytes)))
        parts.append(group_bytes)

        by_topic: dict[str, list[tuple[int, OffsetAndMetadata]]] = defaultdict(list)
        for (topic, partition), om in offsets.items():
            by_topic[topic].append((partition, om))

        parts.append(struct.pack("!I", len(by_topic)))
        for topic, entries in by_topic.items():
            topic_bytes = topic.encode("utf-8")
            parts.append(struct.pack("!H", len(topic_bytes)))
            parts.append(topic_bytes)
            parts.append(struct.pack("!I", len(entries)))
            for pid, om in entries:
                parts.append(struct.pack("!i", pid))
                parts.append(om.serialize())

        payload = b"".join(parts)
        conn = await self._connection_factory()
        await conn.send_frame(FrameType.OFFSET_COMMIT, payload)

    def resolve_offset(
        self, tp: TopicPartition, earliest: int, latest: int
    ) -> int:
        committed = self._store.get_committed(tp)
        if committed is not None:
            return committed.offset

        if self._reset_policy == OffsetResetPolicy.EARLIEST:
            return earliest
        elif self._reset_policy == OffsetResetPolicy.LATEST:
            return latest
        else:
            raise RuntimeError(
                f"No committed offset for {tp} and reset policy is NONE"
            )

    def on_partitions_revoked(self, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            self._store.remove(tp)

    def on_partitions_assigned(self, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            committed = self._store.get_committed(tp)
            if committed is not None:
                self._store.set_position(tp, committed.offset)

    async def close(self) -> None:
        self._closed = True
        self.stop_auto_commit()
        if self._pending_commits:
            try:
                await self._flush_pending_commits()
            except Exception:
                pass
