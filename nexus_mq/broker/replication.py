import asyncio
import struct
import json
import time
import logging
from dataclasses import dataclass, field
from enum import IntEnum, auto
from typing import Optional, Dict, List, Set, Any, Tuple

from nexus_mq.broker.partition import (
    Partition,
    PartitionRole,
    PartitionState,
    RecordEntry,
    ReplicaInfo,
)

logger = logging.getLogger(__name__)

REPLICATION_FETCH_INTERVAL = 0.5
REPLICATION_FETCH_MAX_BYTES = 1024 * 1024
REPLICA_LAG_TIME_MAX_MS = 10000
REPLICA_LAG_MAX_MESSAGES = 4000
ISR_CHECK_INTERVAL = 5.0
REPLICATION_PORT_OFFSET = 1000


class ReplicationState(IntEnum):
    IDLE = auto()
    FETCHING = auto()
    SYNCING = auto()
    CAUGHT_UP = auto()
    STALLED = auto()
    STOPPED = auto()


class ReplicationMessageType(IntEnum):
    FETCH_REQUEST = 1
    FETCH_RESPONSE = 2
    LEADER_EPOCH_REQUEST = 3
    LEADER_EPOCH_RESPONSE = 4
    TRUNCATE = 5
    TRUNCATE_ACK = 6


@dataclass
class ReplicationPeer:
    broker_id: int
    host: str
    port: int
    reader: Optional[asyncio.StreamReader] = None
    writer: Optional[asyncio.StreamWriter] = None
    state: ReplicationState = ReplicationState.IDLE
    last_fetch_time: float = 0.0
    last_offset: int = -1
    fetch_task: Optional[asyncio.Task] = None
    consecutive_errors: int = 0
    connected: bool = False


@dataclass
class ReplicationStats:
    total_fetched: int = 0
    total_bytes_fetched: int = 0
    total_fetch_errors: int = 0
    avg_fetch_latency_ms: float = 0.0
    fetch_count: int = 0


class ReplicationManager:
    def __init__(
        self,
        broker_id: int,
        broker_host: str = "localhost",
        broker_port: int = 9090,
        fetch_interval: float = REPLICATION_FETCH_INTERVAL,
        fetch_max_bytes: int = REPLICATION_FETCH_MAX_BYTES,
        lag_time_max_ms: float = REPLICA_LAG_TIME_MAX_MS,
        lag_max_messages: int = REPLICA_LAG_MAX_MESSAGES,
    ):
        self._broker_id = broker_id
        self._broker_host = broker_host
        self._broker_port = broker_port
        self._fetch_interval = fetch_interval
        self._fetch_max_bytes = fetch_max_bytes
        self._lag_time_max_ms = lag_time_max_ms
        self._lag_max_messages = lag_max_messages
        self._peers: Dict[int, ReplicationPeer] = {}
        self._partitions: Dict[Tuple[str, int], Partition] = {}
        self._fetch_tasks: Dict[Tuple[str, int], asyncio.Task] = {}
        self._running = False
        self._isr_check_task: Optional[asyncio.Task] = None
        self._replication_server: Optional[asyncio.AbstractServer] = None
        self._stats: Dict[Tuple[str, int], ReplicationStats] = {}
        self._lock = asyncio.Lock()

    @property
    def broker_id(self) -> int:
        return self._broker_id

    @property
    def is_running(self) -> bool:
        return self._running

    def register_peer(self, broker_id: int, host: str, port: int) -> None:
        if broker_id == self._broker_id:
            return
        self._peers[broker_id] = ReplicationPeer(
            broker_id=broker_id, host=host, port=port
        )

    def unregister_peer(self, broker_id: int) -> None:
        peer = self._peers.pop(broker_id, None)
        if peer and peer.writer:
            peer.writer.close()

    def register_partition(self, topic: str, partition_id: int, partition: Partition) -> None:
        key = (topic, partition_id)
        self._partitions[key] = partition
        self._stats[key] = ReplicationStats()

    def unregister_partition(self, topic: str, partition_id: int) -> None:
        key = (topic, partition_id)
        self._partitions.pop(key, None)
        self._stats.pop(key, None)
        task = self._fetch_tasks.pop(key, None)
        if task:
            task.cancel()

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        repl_port = self._broker_port + REPLICATION_PORT_OFFSET
        self._replication_server = await asyncio.start_server(
            self._handle_replication_connection,
            self._broker_host,
            repl_port,
        )
        self._isr_check_task = asyncio.create_task(self._isr_check_loop())
        await self._start_follower_fetch_loops()
        logger.info(
            "Replication manager started on broker %d (replication port %d)",
            self._broker_id, repl_port,
        )

    async def stop(self) -> None:
        if not self._running:
            return
        self._running = False
        if self._isr_check_task:
            self._isr_check_task.cancel()
            try:
                await self._isr_check_task
            except asyncio.CancelledError:
                pass
        for task in list(self._fetch_tasks.values()):
            task.cancel()
        self._fetch_tasks.clear()
        for peer in self._peers.values():
            await self._disconnect_peer(peer)
        if self._replication_server:
            self._replication_server.close()
            await self._replication_server.wait_closed()
        logger.info("Replication manager stopped on broker %d", self._broker_id)

    async def _connect_to_peer(self, peer: ReplicationPeer) -> bool:
        if peer.connected:
            return True
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(peer.host, peer.port + REPLICATION_PORT_OFFSET),
                timeout=5.0,
            )
            peer.reader = reader
            peer.writer = writer
            peer.connected = True
            peer.consecutive_errors = 0
            peer.state = ReplicationState.FETCHING
            logger.debug("Connected to peer %d at %s:%d", peer.broker_id, peer.host, peer.port)
            return True
        except (OSError, asyncio.TimeoutError) as exc:
            peer.consecutive_errors += 1
            peer.state = ReplicationState.STALLED
            logger.warning(
                "Failed to connect to peer %d: %s (attempt %d)",
                peer.broker_id, exc, peer.consecutive_errors,
            )
            return False

    async def _disconnect_peer(self, peer: ReplicationPeer) -> None:
        peer.connected = False
        peer.state = ReplicationState.STOPPED
        if peer.writer:
            try:
                peer.writer.close()
                await peer.writer.wait_closed()
            except Exception:
                pass
            peer.writer = None
            peer.reader = None

    async def _start_follower_fetch_loops(self) -> None:
        for key, partition in self._partitions.items():
            if partition.role == PartitionRole.FOLLOWER:
                self._start_fetch_loop(key[0], key[1], partition)

    def _start_fetch_loop(self, topic: str, partition_id: int, partition: Partition) -> None:
        key = (topic, partition_id)
        if key in self._fetch_tasks:
            return
        task = asyncio.create_task(self._follower_fetch_loop(topic, partition_id, partition))
        self._fetch_tasks[key] = task
        task.add_done_callback(lambda t: self._fetch_tasks.pop(key, None))

    async def _follower_fetch_loop(
        self, topic: str, partition_id: int, partition: Partition
    ) -> None:
        key = (topic, partition_id)
        while self._running and partition.role == PartitionRole.FOLLOWER:
            leader_id = self._find_leader(partition)
            if leader_id is None or leader_id not in self._peers:
                await asyncio.sleep(self._fetch_interval * 2)
                continue
            peer = self._peers[leader_id]
            if not peer.connected:
                connected = await self._connect_to_peer(peer)
                if not connected:
                    backoff = min(30.0, self._fetch_interval * (2 ** peer.consecutive_errors))
                    await asyncio.sleep(backoff)
                    continue
            try:
                await self._fetch_from_leader(peer, topic, partition_id, partition)
            except (ConnectionResetError, BrokenPipeError, asyncio.IncompleteReadError):
                await self._disconnect_peer(peer)
                logger.warning("Lost connection to leader %d for %s-%d", leader_id, topic, partition_id)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                logger.error("Fetch error for %s-%d: %s", topic, partition_id, exc)
                stats = self._stats.get(key)
                if stats:
                    stats.total_fetch_errors += 1
            await asyncio.sleep(self._fetch_interval)

    async def _fetch_from_leader(
        self,
        peer: ReplicationPeer,
        topic: str,
        partition_id: int,
        partition: Partition,
    ) -> None:
        key = (topic, partition_id)
        fetch_offset = partition.log_end_offset
        request = {
            "type": int(ReplicationMessageType.FETCH_REQUEST),
            "broker_id": self._broker_id,
            "topic": topic,
            "partition": partition_id,
            "offset": fetch_offset,
            "max_bytes": self._fetch_max_bytes,
            "leader_epoch": partition.leader_epoch,
        }
        request_data = json.dumps(request).encode("utf-8")
        header = struct.pack("!I", len(request_data))
        start_time = time.time()
        peer.writer.write(header + request_data)
        await peer.writer.drain()
        resp_header = await asyncio.wait_for(
            peer.reader.readexactly(4), timeout=10.0
        )
        resp_len = struct.unpack("!I", resp_header)[0]
        resp_data = await asyncio.wait_for(
            peer.reader.readexactly(resp_len), timeout=10.0
        )
        latency_ms = (time.time() - start_time) * 1000
        response = json.loads(resp_data.decode("utf-8"))
        records_data = response.get("records", [])
        leader_hw = response.get("high_watermark", -1)
        leader_leo = response.get("log_end_offset", 0)
        truncate_to = response.get("truncate_to", -1)
        if truncate_to >= 0 and truncate_to < partition.log_end_offset:
            await partition.truncate_to(truncate_to)
            logger.info(
                "Truncated %s-%d to offset %d on follower %d",
                topic, partition_id, truncate_to, self._broker_id,
            )
        if records_data:
            entries = []
            for rd in records_data:
                entry = RecordEntry(
                    offset=rd["offset"],
                    key=rd.get("key", "").encode("utf-8") if isinstance(rd.get("key"), str) else rd.get("key", b""),
                    value=rd.get("value", "").encode("utf-8") if isinstance(rd.get("value"), str) else rd.get("value", b""),
                    timestamp=rd.get("timestamp", int(time.time() * 1000)),
                )
                entries.append(entry)
            await partition.append_as_follower(entries)
            stats = self._stats.get(key)
            if stats:
                stats.total_fetched += len(entries)
                stats.total_bytes_fetched += resp_len
                stats.fetch_count += 1
                if stats.fetch_count > 0:
                    stats.avg_fetch_latency_ms = (
                        (stats.avg_fetch_latency_ms * (stats.fetch_count - 1) + latency_ms)
                        / stats.fetch_count
                    )

        if leader_hw >= 0:
            partition.update_high_watermark(leader_hw)
        peer.last_fetch_time = time.time()
        peer.last_offset = partition.log_end_offset - 1

    def _find_leader(self, partition: Partition) -> Optional[int]:
        for bid, replica in partition.get_all_replicas().items():
            if replica.role == PartitionRole.LEADER:
                return bid
        return None

    async def _handle_replication_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peername = writer.get_extra_info("peername", ("unknown", 0))
        logger.debug("Replication connection from %s", peername)
        try:
            while self._running:
                header = await asyncio.wait_for(reader.readexactly(4), timeout=30.0)
                msg_len = struct.unpack("!I", header)[0]
                data = await asyncio.wait_for(reader.readexactly(msg_len), timeout=10.0)
                request = json.loads(data.decode("utf-8"))
                response = await self._handle_replication_request(request)
                resp_data = json.dumps(response).encode("utf-8")
                resp_header = struct.pack("!I", len(resp_data))
                writer.write(resp_header + resp_data)
                await writer.drain()
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionResetError):
            pass
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.error("Replication handler error: %s", exc)
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_replication_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        msg_type = request.get("type", 0)

        if msg_type == int(ReplicationMessageType.FETCH_REQUEST):
            return await self._handle_fetch_request(request)
        if msg_type == int(ReplicationMessageType.LEADER_EPOCH_REQUEST):
            return await self._handle_epoch_request(request)

        return {"error": "unknown_message_type", "type": msg_type}

    async def _handle_fetch_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        topic = request.get("topic", "")
        partition_id = request.get("partition", 0)
        offset = request.get("offset", 0)
        max_bytes = request.get("max_bytes", self._fetch_max_bytes)
        follower_id = request.get("broker_id", -1)
        leader_epoch = request.get("leader_epoch", 0)

        key = (topic, partition_id)
        partition = self._partitions.get(key)
        if partition is None:
            return {"error": "partition_not_found", "topic": topic, "partition": partition_id}

        if partition.role != PartitionRole.LEADER:
            return {"error": "not_leader", "topic": topic, "partition": partition_id}

        truncate_to = -1
        if leader_epoch < partition.leader_epoch:
            truncate_to = partition.high_watermark

        records = await partition.fetch_raw(offset, max_records=500)
        records_data = []
        total_bytes = 0
        for rec in records:
            if total_bytes >= max_bytes and records_data:
                break
            rec_dict = {
                "offset": rec.offset,
                "key": rec.key.decode("utf-8", errors="replace") if rec.key else "",
                "value": rec.value.decode("utf-8", errors="replace") if rec.value else "",
                "timestamp": rec.timestamp,
            }
            records_data.append(rec_dict)
            total_bytes += len(rec.key) + len(rec.value)

        if follower_id >= 0:
            last_offset = records[-1].offset if records else offset - 1
            partition.update_replica_offset(follower_id, max(last_offset, offset - 1))

        return {
            "type": int(ReplicationMessageType.FETCH_RESPONSE),
            "topic": topic,
            "partition": partition_id,
            "records": records_data,
            "high_watermark": partition.high_watermark,
            "log_end_offset": partition.log_end_offset,
            "leader_epoch": partition.leader_epoch,
            "truncate_to": truncate_to,
        }

    async def _handle_epoch_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        topic = request.get("topic", "")
        partition_id = request.get("partition", 0)
        key = (topic, partition_id)
        partition = self._partitions.get(key)
        if partition is None:
            return {"error": "partition_not_found"}
        return {
            "type": int(ReplicationMessageType.LEADER_EPOCH_RESPONSE),
            "topic": topic,
            "partition": partition_id,
            "leader_epoch": partition.leader_epoch,
            "log_end_offset": partition.log_end_offset,
        }

    async def _isr_check_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(ISR_CHECK_INTERVAL)
            except asyncio.CancelledError:
                return
            await self._check_all_isr()

    async def _check_all_isr(self) -> None:
        now = time.time()
        for key, partition in self._partitions.items():
            if partition.role != PartitionRole.LEADER:
                continue
            for bid, replica in partition.get_all_replicas().items():
                if bid == self._broker_id:
                    continue
                if replica.last_fetch_time == 0:
                    continue
                time_since_fetch = (now - replica.last_fetch_time) * 1000
                if time_since_fetch > self._lag_time_max_ms:
                    if replica.is_in_sync:
                        partition.update_replica_offset(bid, replica.last_offset)
                elif replica.lag > self._lag_max_messages:
                    if replica.is_in_sync:
                        partition.update_replica_offset(bid, replica.last_offset)

    def on_leader_change(self, topic: str, partition_id: int, new_leader: int) -> None:
        key = (topic, partition_id)
        partition = self._partitions.get(key)
        if partition is None:
            return
        if new_leader == self._broker_id:
            task = self._fetch_tasks.pop(key, None)
            if task:
                task.cancel()
        else:
            if partition.role == PartitionRole.FOLLOWER:
                self._start_fetch_loop(topic, partition_id, partition)

    def get_replication_stats(self, topic: str, partition_id: int) -> Optional[ReplicationStats]:
        return self._stats.get((topic, partition_id))

    def get_all_replication_stats(self) -> Dict[Tuple[str, int], ReplicationStats]:
        return dict(self._stats)

    async def trigger_catchup(self, topic: str, partition_id: int) -> None:
        key = (topic, partition_id)
        partition = self._partitions.get(key)
        if partition is None or partition.role != PartitionRole.FOLLOWER:
            return
        if key in self._fetch_tasks:
            return
        self._start_fetch_loop(topic, partition_id, partition)
        logger.info("Triggered catch-up for %s-%d on broker %d", topic, partition_id, self._broker_id)
