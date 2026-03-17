import asyncio
import time
import struct
import logging
from dataclasses import dataclass, field
from enum import IntEnum, auto
from typing import Optional, Dict, List, Set, Any, Tuple

logger = logging.getLogger(__name__)


class PartitionRole(IntEnum):
    LEADER = auto()
    FOLLOWER = auto()
    OBSERVER = auto()
    OFFLINE = auto()


class PartitionState(IntEnum):
    OFFLINE = auto()
    STARTING = auto()
    RECOVERING = auto()
    ONLINE = auto()
    UNDER_REPLICATED = auto()
    SHUTTING_DOWN = auto()


@dataclass
class ReplicaInfo:
    broker_id: int
    role: PartitionRole
    last_offset: int = -1
    last_fetch_time: float = 0.0
    lag: int = 0
    is_in_sync: bool = True
    is_alive: bool = True
    caught_up: bool = False


@dataclass
class RecordEntry:
    offset: int
    key: bytes
    value: bytes
    timestamp: int
    headers: Dict[str, bytes] = field(default_factory=dict)


class PartitionLog:
    def __init__(self, max_segment_size: int = 64 * 1024 * 1024):
        self._records: List[RecordEntry] = []
        self._next_offset: int = 0
        self._max_segment_size = max_segment_size
        self._size_bytes: int = 0
        self._lock = asyncio.Lock()

    @property
    def next_offset(self) -> int:
        return self._next_offset

    @property
    def size(self) -> int:
        return len(self._records)

    @property
    def size_bytes(self) -> int:
        return self._size_bytes

    @property
    def earliest_offset(self) -> int:
        if self._records:
            return self._records[0].offset
        return 0

    async def append(self, key: bytes, value: bytes, timestamp: Optional[int] = None,
                     headers: Optional[Dict[str, bytes]] = None) -> int:
        async with self._lock:
            offset = self._next_offset
            ts = timestamp if timestamp is not None else int(time.time() * 1000)
            entry = RecordEntry(
                offset=offset,
                key=key,
                value=value,
                timestamp=ts,
                headers=headers or {},
            )
            self._records.append(entry)
            self._next_offset += 1
            self._size_bytes += len(key) + len(value) + 24
            return offset

    async def read(self, offset: int, max_records: int = 100) -> List[RecordEntry]:
        async with self._lock:
            if offset < 0 or offset >= self._next_offset:
                return []
            start_idx = offset - (self._records[0].offset if self._records else 0)
            if start_idx < 0:
                start_idx = 0
            end_idx = min(start_idx + max_records, len(self._records))
            return list(self._records[start_idx:end_idx])

    async def read_bytes(self, offset: int, max_bytes: int) -> List[RecordEntry]:
        async with self._lock:
            if offset < 0 or offset >= self._next_offset:
                return []
            start_idx = offset - (self._records[0].offset if self._records else 0)
            if start_idx < 0:
                start_idx = 0
            result = []
            total = 0
            for i in range(start_idx, len(self._records)):
                rec = self._records[i]
                rec_size = len(rec.key) + len(rec.value) + 24
                if total + rec_size > max_bytes and result:
                    break
                result.append(rec)
                total += rec_size
            return result

    async def truncate_to(self, offset: int) -> int:
        async with self._lock:
            if not self._records:
                return 0
            base = self._records[0].offset
            cut_idx = offset - base
            if cut_idx <= 0:
                removed = len(self._records)
                self._records.clear()
                self._size_bytes = 0
                self._next_offset = offset
                return removed
            if cut_idx >= len(self._records):
                return 0
            removed = len(self._records) - cut_idx
            self._records = self._records[:cut_idx]
            self._next_offset = offset
            self._size_bytes = sum(len(r.key) + len(r.value) + 24 for r in self._records)
            return removed


class Partition:
    def __init__(
        self,
        topic: str,
        partition_id: int,
        broker_id: int,
        role: PartitionRole = PartitionRole.FOLLOWER,
        replica_brokers: Optional[List[int]] = None,
        max_segment_size: int = 64 * 1024 * 1024,
    ):
        self._topic = topic
        self._partition_id = partition_id
        self._broker_id = broker_id
        self._role = role
        self._state = PartitionState.STARTING
        self._log = PartitionLog(max_segment_size)
        self._high_watermark: int = -1
        self._log_start_offset: int = 0
        self._leader_epoch: int = 0
        self._replicas: Dict[int, ReplicaInfo] = {}
        self._isr: Set[int] = set()
        self._lock = asyncio.Lock()
        self._append_lock = asyncio.Lock()
        self._replica_lag_max_ms: float = 10000.0
        self._replica_lag_max_messages: int = 4000
        self._min_isr: int = 1
        self._created_at: float = time.time()
        self._last_append_time: float = 0.0
        self._message_count: int = 0
        self._bytes_in: int = 0
        self._bytes_out: int = 0

        if replica_brokers:
            for bid in replica_brokers:
                r = PartitionRole.LEADER if bid == broker_id and role == PartitionRole.LEADER else PartitionRole.FOLLOWER
                self._replicas[bid] = ReplicaInfo(broker_id=bid, role=r)
                self._isr.add(bid)

    @property
    def topic(self) -> str:
        return self._topic

    @property
    def partition_id(self) -> int:
        return self._partition_id

    @property
    def broker_id(self) -> int:
        return self._broker_id

    @property
    def role(self) -> PartitionRole:
        return self._role

    @property
    def state(self) -> PartitionState:
        return self._state

    @property
    def high_watermark(self) -> int:
        return self._high_watermark

    @property
    def log_end_offset(self) -> int:
        return self._log.next_offset

    @property
    def log_start_offset(self) -> int:
        return self._log_start_offset

    @property
    def leader_epoch(self) -> int:
        return self._leader_epoch

    @property
    def isr(self) -> Set[int]:
        return set(self._isr)

    @property
    def replica_count(self) -> int:
        return len(self._replicas)

    @property
    def is_under_replicated(self) -> bool:
        return len(self._isr) < len(self._replicas)

    @property
    def stats(self) -> Dict[str, Any]:
        return {
            "topic": self._topic,
            "partition_id": self._partition_id,
            "role": self._role.name,
            "state": self._state.name,
            "high_watermark": self._high_watermark,
            "log_end_offset": self.log_end_offset,
            "log_start_offset": self._log_start_offset,
            "leader_epoch": self._leader_epoch,
            "isr": list(self._isr),
            "replicas": list(self._replicas.keys()),
            "message_count": self._message_count,
            "bytes_in": self._bytes_in,
            "bytes_out": self._bytes_out,
        }

    async def start(self) -> None:
        self._state = PartitionState.ONLINE
        logger.info(
            "Partition %s-%d started as %s on broker %d",
            self._topic, self._partition_id, self._role.name, self._broker_id,
        )

    async def stop(self) -> None:
        self._state = PartitionState.SHUTTING_DOWN
        self._state = PartitionState.OFFLINE
        logger.info("Partition %s-%d stopped", self._topic, self._partition_id)

    def become_leader(self, epoch: int) -> None:
        self._role = PartitionRole.LEADER
        self._leader_epoch = epoch
        if self._broker_id in self._replicas:
            self._replicas[self._broker_id].role = PartitionRole.LEADER
        logger.info(
            "Partition %s-%d became leader (epoch %d)",
            self._topic, self._partition_id, epoch,
        )

    def become_follower(self, epoch: int, leader_id: int) -> None:
        self._role = PartitionRole.FOLLOWER
        self._leader_epoch = epoch
        if self._broker_id in self._replicas:
            self._replicas[self._broker_id].role = PartitionRole.FOLLOWER
        if leader_id in self._replicas:
            self._replicas[leader_id].role = PartitionRole.LEADER
        logger.info(
            "Partition %s-%d became follower (epoch %d, leader=%d)",
            self._topic, self._partition_id, epoch, leader_id,
        )

    async def append(self, key: bytes, value: bytes,
                     timestamp: Optional[int] = None,
                     headers: Optional[Dict[str, bytes]] = None) -> int:
        if self._role != PartitionRole.LEADER:
            raise ValueError("Cannot append to non-leader partition")
        if self._state != PartitionState.ONLINE:
            raise ValueError(f"Partition not online: {self._state.name}")
        async with self._append_lock:
            offset = await self._log.append(key, value, timestamp, headers)
            self._message_count += 1
            self._bytes_in += len(key) + len(value)
            self._last_append_time = time.time()
            if self._broker_id in self._replicas:
                self._replicas[self._broker_id].last_offset = offset
            self._maybe_advance_high_watermark()
            return offset

    async def append_as_follower(self, records: List[RecordEntry]) -> int:
        if self._state not in (PartitionState.ONLINE, PartitionState.RECOVERING):
            raise ValueError(f"Partition not available: {self._state.name}")
        last_offset = -1
        for record in records:
            offset = await self._log.append(
                record.key, record.value, record.timestamp, record.headers
            )
            last_offset = offset
            self._message_count += 1
            self._bytes_in += len(record.key) + len(record.value)
        if self._broker_id in self._replicas:
            self._replicas[self._broker_id].last_offset = last_offset
        return last_offset

    async def fetch(self, offset: int, max_bytes: int = 1024 * 1024) -> List[Dict[str, Any]]:
        records = await self._log.read_bytes(offset, max_bytes)
        result = []
        total_bytes = 0
        for rec in records:
            entry = {
                "offset": rec.offset,
                "key": rec.key.decode("utf-8", errors="replace") if rec.key else "",
                "value": rec.value.decode("utf-8", errors="replace") if rec.value else "",
                "timestamp": rec.timestamp,
            }
            total_bytes += len(rec.key) + len(rec.value)
            result.append(entry)
        self._bytes_out += total_bytes
        return result

    async def fetch_raw(self, offset: int, max_records: int = 100) -> List[RecordEntry]:
        return await self._log.read(offset, max_records)

    def update_replica_offset(self, broker_id: int, offset: int) -> None:
        if broker_id in self._replicas:
            replica = self._replicas[broker_id]
            replica.last_offset = offset
            replica.last_fetch_time = time.time()
            replica.lag = max(0, self.log_end_offset - 1 - offset)
            self._check_replica_sync(broker_id)
            self._maybe_advance_high_watermark()

    def _check_replica_sync(self, broker_id: int) -> None:
        if broker_id not in self._replicas:
            return
        replica = self._replicas[broker_id]
        now = time.time()
        time_lag = (now - replica.last_fetch_time) * 1000 if replica.last_fetch_time > 0 else 0
        if replica.is_in_sync:
            if replica.lag > self._replica_lag_max_messages or time_lag > self._replica_lag_max_ms:
                replica.is_in_sync = False
                self._isr.discard(broker_id)
                if len(self._isr) < len(self._replicas):
                    self._state = PartitionState.UNDER_REPLICATED
                logger.warning(
                    "Replica %d removed from ISR for %s-%d (lag=%d, time_lag=%.0fms)",
                    broker_id, self._topic, self._partition_id, replica.lag, time_lag,
                )
        else:
            if replica.lag <= self._replica_lag_max_messages and time_lag <= self._replica_lag_max_ms:
                replica.is_in_sync = True
                replica.caught_up = True
                self._isr.add(broker_id)
                if len(self._isr) >= len(self._replicas):
                    self._state = PartitionState.ONLINE
                logger.info(
                    "Replica %d added back to ISR for %s-%d",
                    broker_id, self._topic, self._partition_id,
                )

    def _maybe_advance_high_watermark(self) -> None:
        if self._role != PartitionRole.LEADER:
            return
        if not self._isr:
            return
        isr_offsets = []
        for bid in self._isr:
            if bid in self._replicas:
                isr_offsets.append(self._replicas[bid].last_offset)
        if not isr_offsets:
            return
        new_hw = min(isr_offsets)
        if new_hw > self._high_watermark:
            self._high_watermark = new_hw

    def update_high_watermark(self, hw: int) -> None:
        if hw > self._high_watermark:
            self._high_watermark = hw

    async def truncate_to(self, offset: int) -> int:
        return await self._log.truncate_to(offset)

    async def recover(self, leader_hw: int) -> None:
        self._state = PartitionState.RECOVERING
        leo = self.log_end_offset
        if leo > leader_hw:
            removed = await self.truncate_to(leader_hw)
            logger.info(
                "Partition %s-%d truncated %d records during recovery (leo=%d -> %d)",
                self._topic, self._partition_id, removed, leo, leader_hw,
            )
        self._state = PartitionState.ONLINE

    def get_replica_info(self, broker_id: int) -> Optional[ReplicaInfo]:
        return self._replicas.get(broker_id)

    def get_all_replicas(self) -> Dict[int, ReplicaInfo]:
        return dict(self._replicas)

    def add_replica(self, broker_id: int) -> None:
        if broker_id not in self._replicas:
            self._replicas[broker_id] = ReplicaInfo(
                broker_id=broker_id, role=PartitionRole.FOLLOWER
            )
            self._isr.add(broker_id)

    def remove_replica(self, broker_id: int) -> None:
        self._replicas.pop(broker_id, None)
        self._isr.discard(broker_id)

    def mark_replica_alive(self, broker_id: int, alive: bool) -> None:
        if broker_id in self._replicas:
            self._replicas[broker_id].is_alive = alive
            if not alive:
                self._replicas[broker_id].is_in_sync = False
                self._isr.discard(broker_id)
