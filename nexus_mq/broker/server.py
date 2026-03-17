import asyncio
import struct
import time
import uuid
import json
import logging
from dataclasses import dataclass, field
from enum import IntEnum, auto
from typing import Optional, Dict, Set, Callable, Awaitable, Any, Tuple

from nexus_mq.protocol.frames import Frame, FrameEncoder, FrameDecoder, MAGIC_BYTES


logger = logging.getLogger(__name__)

FRAME_HEADER_SIZE = 12
MAX_FRAME_SIZE = 16 * 1024 * 1024
MAGIC = 0x4E58


class CommandType(IntEnum):
    PRODUCE = 1
    FETCH = 2
    METADATA = 3
    OFFSET_COMMIT = 4
    OFFSET_FETCH = 5
    HEARTBEAT = 6
    JOIN_GROUP = 7
    LEAVE_GROUP = 8
    SYNC_GROUP = 9
    CREATE_TOPIC = 10
    DELETE_TOPIC = 11
    DESCRIBE_TOPIC = 12


class ConnectionState(IntEnum):
    CONNECTING = auto()
    CONNECTED = auto()
    AUTHENTICATED = auto()
    CLOSING = auto()
    CLOSED = auto()


class ErrorCode(IntEnum):
    NONE = 0
    UNKNOWN = -1
    INVALID_FRAME = 1
    UNSUPPORTED_COMMAND = 2
    TOPIC_NOT_FOUND = 3
    PARTITION_NOT_FOUND = 4
    NOT_LEADER = 5
    INVALID_OFFSET = 6
    GROUP_NOT_FOUND = 7
    REBALANCE_IN_PROGRESS = 8
    TOPIC_ALREADY_EXISTS = 9
    INVALID_REPLICATION_FACTOR = 10
    BROKER_NOT_AVAILABLE = 11
    REQUEST_TIMED_OUT = 12


@dataclass
class ClientSession:
    session_id: str
    client_id: str
    remote_addr: Tuple[str, int]
    state: ConnectionState
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    created_at: float = field(default_factory=time.time)
    last_heartbeat: float = field(default_factory=time.time)
    subscribed_topics: Set[str] = field(default_factory=set)
    group_memberships: Dict[str, str] = field(default_factory=dict)
    pending_requests: Dict[int, asyncio.Future] = field(default_factory=dict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    @property
    def is_alive(self) -> bool:
        return self.state in (ConnectionState.CONNECTED, ConnectionState.AUTHENTICATED)

    @property
    def idle_time(self) -> float:
        return time.time() - self.last_heartbeat


RequestHandler = Callable[[ClientSession, Frame], Awaitable[Frame]]


class BrokerServer:
    def __init__(
        self,
        broker_id: int,
        host: str = "0.0.0.0",
        port: int = 9090,
        max_connections: int = 1024,
        session_timeout_ms: int = 30000,
        max_request_size: int = MAX_FRAME_SIZE,
    ):
        self._broker_id = broker_id
        self._host = host
        self._port = port
        self._max_connections = max_connections
        self._session_timeout = session_timeout_ms / 1000.0
        self._max_request_size = max_request_size
        self._server: Optional[asyncio.AbstractServer] = None
        self._sessions: Dict[str, ClientSession] = {}
        self._handlers: Dict[CommandType, RequestHandler] = {}
        self._running = False
        self._shutdown_event = asyncio.Event()
        self._connection_semaphore = asyncio.Semaphore(max_connections)
        self._encoder = FrameEncoder()
        self._decoder = FrameDecoder()
        self._request_count = 0
        self._error_count = 0
        self._bytes_received = 0
        self._bytes_sent = 0
        self._started_at: Optional[float] = None
        self._background_tasks: Set[asyncio.Task] = set()
        self._topic_manager = None
        self._replication_manager = None
        self._controller = None

    @property
    def broker_id(self) -> int:
        return self._broker_id

    @property
    def address(self) -> Tuple[str, int]:
        return self._host, self._port

    @property
    def session_count(self) -> int:
        return len(self._sessions)

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def stats(self) -> Dict[str, Any]:
        uptime = time.time() - self._started_at if self._started_at else 0
        return {
            "broker_id": self._broker_id,
            "host": self._host,
            "port": self._port,
            "uptime_seconds": uptime,
            "active_sessions": len(self._sessions),
            "total_requests": self._request_count,
            "total_errors": self._error_count,
            "bytes_received": self._bytes_received,
            "bytes_sent": self._bytes_sent,
        }

    def set_topic_manager(self, manager: Any) -> None:
        self._topic_manager = manager

    def set_replication_manager(self, manager: Any) -> None:
        self._replication_manager = manager

    def set_controller(self, controller: Any) -> None:
        self._controller = controller

    def register_handler(self, command: CommandType, handler: RequestHandler) -> None:
        self._handlers[command] = handler

    def unregister_handler(self, command: CommandType) -> None:
        self._handlers.pop(command, None)

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._started_at = time.time()
        self._shutdown_event.clear()
        self._register_default_handlers()
        self._server = await asyncio.start_server(
            self._handle_connection, self._host, self._port
        )
        reaper = asyncio.create_task(self._session_reaper())
        self._background_tasks.add(reaper)
        reaper.add_done_callback(self._background_tasks.discard)
        logger.info("Broker %d listening on %s:%d", self._broker_id, self._host, self._port)

    async def stop(self) -> None:
        if not self._running:
            return
        self._running = False
        self._shutdown_event.set()
        for task in list(self._background_tasks):
            task.cancel()
        await self._close_all_sessions()
        if self._server:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        logger.info("Broker %d stopped", self._broker_id)

    async def _handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peername = writer.get_extra_info("peername", ("unknown", 0))
        if not await self._connection_semaphore.acquire():
            writer.close()
            return
        session_id = uuid.uuid4().hex
        session = ClientSession(
            session_id=session_id,
            client_id="",
            remote_addr=peername,
            state=ConnectionState.CONNECTED,
            reader=reader,
            writer=writer,
        )
        self._sessions[session_id] = session
        logger.debug("New connection from %s, session=%s", peername, session_id)
        try:
            await self._read_loop(session)
        except asyncio.CancelledError:
            pass
        except ConnectionResetError:
            logger.debug("Connection reset by %s", peername)
        except Exception as exc:
            logger.error("Session %s error: %s", session_id, exc)
            self._error_count += 1
        finally:
            await self._close_session(session)
            self._connection_semaphore.release()

    async def _read_loop(self, session: ClientSession) -> None:
        while self._running and session.is_alive:
            try:
                frame = await self._read_frame(session)
            except asyncio.IncompleteReadError:
                break
            except asyncio.TimeoutError:
                break
            if frame is None:
                break
            self._request_count += 1
            session.last_heartbeat = time.time()
            response = await self._dispatch(session, frame)
            if response is not None:
                await self._write_frame(session, response)

    async def _read_frame(self, session: ClientSession) -> Optional[Frame]:
        header = await asyncio.wait_for(
            session.reader.readexactly(FRAME_HEADER_SIZE),
            timeout=self._session_timeout,
        )
        self._bytes_received += FRAME_HEADER_SIZE
        magic, length, command_raw, flags = struct.unpack("!HI HH", header)
        if magic != MAGIC:
            raise ValueError(f"Invalid magic: 0x{magic:04X}")
        if length > self._max_request_size:
            raise ValueError(f"Frame too large: {length}")
        payload = b""
        if length > 0:
            payload = await asyncio.wait_for(
                session.reader.readexactly(length),
                timeout=self._session_timeout,
            )
            self._bytes_received += length
        correlation_id = 0
        if len(payload) >= 4:
            correlation_id = struct.unpack("!I", payload[:4])[0]
            payload = payload[4:]
        frame = Frame(
            command_type=CommandType(command_raw),
            correlation_id=correlation_id,
            payload=payload,
            flags=flags,
        )
        return frame

    async def _write_frame(self, session: ClientSession, frame: Frame) -> None:
        async with session._lock:
            corr_bytes = struct.pack("!I", frame.correlation_id)
            full_payload = corr_bytes + frame.payload
            header = struct.pack(
                "!HI HH",
                MAGIC,
                len(full_payload),
                int(frame.command_type),
                frame.flags,
            )
            data = header + full_payload
            session.writer.write(data)
            await session.writer.drain()
            self._bytes_sent += len(data)

    async def _dispatch(self, session: ClientSession, frame: Frame) -> Optional[Frame]:
        command = frame.command_type
        handler = self._handlers.get(command)
        if handler is None:
            return self._error_frame(
                frame, ErrorCode.UNSUPPORTED_COMMAND, f"Unknown command: {command}"
            )
        try:
            return await handler(session, frame)
        except Exception as exc:
            self._error_count += 1
            logger.error("Handler error for command %s: %s", command, exc)
            return self._error_frame(frame, ErrorCode.UNKNOWN, str(exc))

    def _error_frame(self, request: Frame, code: ErrorCode, message: str) -> Frame:
        error_payload = struct.pack("!h", code) + message.encode("utf-8")
        return Frame(
            command_type=request.command_type,
            correlation_id=request.correlation_id,
            payload=error_payload,
            flags=0x8000,
        )

    def _register_default_handlers(self) -> None:
        self.register_handler(CommandType.HEARTBEAT, self._handle_heartbeat)
        self.register_handler(CommandType.METADATA, self._handle_metadata)
        self.register_handler(CommandType.PRODUCE, self._handle_produce)
        self.register_handler(CommandType.FETCH, self._handle_fetch)
        self.register_handler(CommandType.CREATE_TOPIC, self._handle_create_topic)
        self.register_handler(CommandType.DELETE_TOPIC, self._handle_delete_topic)
        self.register_handler(CommandType.DESCRIBE_TOPIC, self._handle_describe_topic)
        self.register_handler(CommandType.OFFSET_COMMIT, self._handle_offset_commit)
        self.register_handler(CommandType.OFFSET_FETCH, self._handle_offset_fetch)
        self.register_handler(CommandType.JOIN_GROUP, self._handle_join_group)
        self.register_handler(CommandType.LEAVE_GROUP, self._handle_leave_group)
        self.register_handler(CommandType.SYNC_GROUP, self._handle_sync_group)

    async def _handle_heartbeat(self, session: ClientSession, frame: Frame) -> Frame:
        session.last_heartbeat = time.time()
        ts = struct.pack("!Q", int(time.time() * 1000))
        return Frame(
            command_type=CommandType.HEARTBEAT,
            correlation_id=frame.correlation_id,
            payload=ts,
            flags=0,
        )

    async def _handle_metadata(self, session: ClientSession, frame: Frame) -> Frame:
        metadata: Dict[str, Any] = {"broker_id": self._broker_id, "topics": {}}
        if self._topic_manager:
            for name in self._topic_manager.list_topics():
                topic_meta = self._topic_manager.get_topic_metadata(name)
                if topic_meta:
                    metadata["topics"][name] = {
                        "partition_count": topic_meta.partition_count,
                        "replication_factor": topic_meta.replication_factor,
                        "partitions": {
                            str(pid): {
                                "leader": pinfo.get("leader", -1),
                                "isr": pinfo.get("isr", []),
                            }
                            for pid, pinfo in topic_meta.partition_info.items()
                        },
                    }
        payload = json.dumps(metadata).encode("utf-8")
        return Frame(
            command_type=CommandType.METADATA,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_produce(self, session: ClientSession, frame: Frame) -> Frame:
        if not self._topic_manager:
            return self._error_frame(frame, ErrorCode.BROKER_NOT_AVAILABLE, "No topic manager")
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        topic_name = request.get("topic", "")
        partition_id = request.get("partition", 0)
        records = request.get("records", [])
        partition = self._topic_manager.get_partition(topic_name, partition_id)
        if partition is None:
            return self._error_frame(frame, ErrorCode.TOPIC_NOT_FOUND, f"Topic {topic_name} not found")
        from nexus_mq.broker.partition import PartitionRole
        if partition.role != PartitionRole.LEADER:
            return self._error_frame(frame, ErrorCode.NOT_LEADER, "Not leader for partition")
        offsets = []
        for record in records:
            key = record.get("key", b"")
            value = record.get("value", "").encode("utf-8") if isinstance(record.get("value"), str) else record.get("value", b"")
            if isinstance(key, str):
                key = key.encode("utf-8")
            offset = await partition.append(key, value, record.get("timestamp"))
            offsets.append(offset)
        result = {"topic": topic_name, "partition": partition_id, "offsets": offsets}
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.PRODUCE,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_fetch(self, session: ClientSession, frame: Frame) -> Frame:
        if not self._topic_manager:
            return self._error_frame(frame, ErrorCode.BROKER_NOT_AVAILABLE, "No topic manager")
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        topic_name = request.get("topic", "")
        partition_id = request.get("partition", 0)
        offset = request.get("offset", 0)
        max_bytes = request.get("max_bytes", 1024 * 1024)
        partition = self._topic_manager.get_partition(topic_name, partition_id)
        if partition is None:
            return self._error_frame(frame, ErrorCode.TOPIC_NOT_FOUND, f"Topic {topic_name} not found")
        records = await partition.fetch(offset, max_bytes)
        result = {
            "topic": topic_name,
            "partition": partition_id,
            "records": records,
            "high_watermark": partition.high_watermark,
        }
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.FETCH,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_create_topic(self, session: ClientSession, frame: Frame) -> Frame:
        if not self._topic_manager:
            return self._error_frame(frame, ErrorCode.BROKER_NOT_AVAILABLE, "No topic manager")
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        topic_name = request.get("topic", "")
        partitions = request.get("partitions", 1)
        replication = request.get("replication_factor", 1)
        config = request.get("config", {})
        try:
            self._topic_manager.create_topic(topic_name, partitions, replication, config)
        except ValueError as exc:
            return self._error_frame(frame, ErrorCode.TOPIC_ALREADY_EXISTS, str(exc))
        result = {"topic": topic_name, "created": True}
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.CREATE_TOPIC,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_delete_topic(self, session: ClientSession, frame: Frame) -> Frame:
        if not self._topic_manager:
            return self._error_frame(frame, ErrorCode.BROKER_NOT_AVAILABLE, "No topic manager")
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        topic_name = request.get("topic", "")
        try:
            self._topic_manager.delete_topic(topic_name)
        except KeyError as exc:
            return self._error_frame(frame, ErrorCode.TOPIC_NOT_FOUND, str(exc))
        result = {"topic": topic_name, "deleted": True}
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.DELETE_TOPIC,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_describe_topic(self, session: ClientSession, frame: Frame) -> Frame:
        if not self._topic_manager:
            return self._error_frame(frame, ErrorCode.BROKER_NOT_AVAILABLE, "No topic manager")
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        topic_name = request.get("topic", "")
        meta = self._topic_manager.get_topic_metadata(topic_name)
        if meta is None:
            return self._error_frame(frame, ErrorCode.TOPIC_NOT_FOUND, f"Topic {topic_name} not found")
        result = {
            "topic": topic_name,
            "partition_count": meta.partition_count,
            "replication_factor": meta.replication_factor,
            "config": meta.config,
            "partitions": {
                str(pid): info for pid, info in meta.partition_info.items()
            },
        }
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.DESCRIBE_TOPIC,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_offset_commit(self, session: ClientSession, frame: Frame) -> Frame:
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        result = {
            "group_id": request.get("group_id", ""),
            "committed": True,
        }
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.OFFSET_COMMIT,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_offset_fetch(self, session: ClientSession, frame: Frame) -> Frame:
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        result = {
            "group_id": request.get("group_id", ""),
            "offsets": {},
        }
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.OFFSET_FETCH,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_join_group(self, session: ClientSession, frame: Frame) -> Frame:
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        group_id = request.get("group_id", "")
        member_id = request.get("member_id", uuid.uuid4().hex)
        session.group_memberships[group_id] = member_id
        result = {
            "group_id": group_id,
            "member_id": member_id,
            "leader": member_id,
            "generation_id": 1,
        }
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.JOIN_GROUP,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_leave_group(self, session: ClientSession, frame: Frame) -> Frame:
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        group_id = request.get("group_id", "")
        session.group_memberships.pop(group_id, None)
        result = {"group_id": group_id, "left": True}
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.LEAVE_GROUP,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _handle_sync_group(self, session: ClientSession, frame: Frame) -> Frame:
        try:
            request = json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._error_frame(frame, ErrorCode.INVALID_FRAME, "Invalid payload")
        result = {
            "group_id": request.get("group_id", ""),
            "assignment": request.get("assignment", {}),
        }
        payload = json.dumps(result).encode("utf-8")
        return Frame(
            command_type=CommandType.SYNC_GROUP,
            correlation_id=frame.correlation_id,
            payload=payload,
            flags=0,
        )

    async def _close_session(self, session: ClientSession) -> None:
        session.state = ConnectionState.CLOSING
        self._sessions.pop(session.session_id, None)
        for future in session.pending_requests.values():
            if not future.done():
                future.cancel()
        session.pending_requests.clear()
        try:
            session.writer.close()
            await session.writer.wait_closed()
        except Exception:
            pass
        session.state = ConnectionState.CLOSED
        logger.debug("Session %s closed", session.session_id)

    async def _close_all_sessions(self) -> None:
        sessions = list(self._sessions.values())
        for session in sessions:
            await self._close_session(session)

    async def _session_reaper(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(5.0)
            except asyncio.CancelledError:
                return
            now = time.time()
            expired = [
                sid
                for sid, s in self._sessions.items()
                if (now - s.last_heartbeat) > self._session_timeout
            ]
            for sid in expired:
                session = self._sessions.get(sid)
                if session:
                    logger.info("Reaping expired session %s (idle %.1fs)", sid, session.idle_time)
                    await self._close_session(session)

    def get_session(self, session_id: str) -> Optional[ClientSession]:
        return self._sessions.get(session_id)

    def get_all_sessions(self) -> Dict[str, ClientSession]:
        return dict(self._sessions)
