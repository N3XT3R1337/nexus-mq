import asyncio
import struct
import time
import uuid
from enum import Enum
from dataclasses import dataclass, field
from typing import Optional, Any, Callable, Awaitable
from collections import defaultdict

from nexus_mq.protocol.frames import (
    Frame,
    FrameType,
    FrameFlags,
    FrameEncoder,
    FrameDecoder,
)


TopicPartition = tuple[str, int]


class GroupState(Enum):
    EMPTY = "empty"
    PREPARING_REBALANCE = "preparing_rebalance"
    COMPLETING_REBALANCE = "completing_rebalance"
    STABLE = "stable"
    DEAD = "dead"


VALID_TRANSITIONS: dict[GroupState, set[GroupState]] = {
    GroupState.EMPTY: {GroupState.PREPARING_REBALANCE, GroupState.DEAD},
    GroupState.PREPARING_REBALANCE: {GroupState.COMPLETING_REBALANCE, GroupState.EMPTY, GroupState.DEAD},
    GroupState.COMPLETING_REBALANCE: {GroupState.STABLE, GroupState.PREPARING_REBALANCE, GroupState.DEAD},
    GroupState.STABLE: {GroupState.PREPARING_REBALANCE, GroupState.DEAD},
    GroupState.DEAD: set(),
}


@dataclass
class GroupMember:
    member_id: str
    client_id: str
    host: str
    session_timeout_ms: int
    rebalance_timeout_ms: int
    subscribed_topics: list[str] = field(default_factory=list)
    assignment: list[TopicPartition] = field(default_factory=list)
    join_timestamp_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    last_heartbeat_ms: int = field(default_factory=lambda: int(time.time() * 1000))

    @property
    def is_expired(self) -> bool:
        elapsed = int(time.time() * 1000) - self.last_heartbeat_ms
        return elapsed > self.session_timeout_ms

    def update_heartbeat(self) -> None:
        self.last_heartbeat_ms = int(time.time() * 1000)

    def serialize_subscription(self) -> bytes:
        parts: list[bytes] = []
        mid_bytes = self.member_id.encode("utf-8")
        parts.append(struct.pack("!H", len(mid_bytes)))
        parts.append(mid_bytes)
        parts.append(struct.pack("!H", len(self.subscribed_topics)))
        for topic in self.subscribed_topics:
            tb = topic.encode("utf-8")
            parts.append(struct.pack("!H", len(tb)))
            parts.append(tb)
        return b"".join(parts)


class GroupStateMachine:
    def __init__(self) -> None:
        self._state = GroupState.EMPTY
        self._state_change_listeners: list[Callable[[GroupState, GroupState], None]] = []

    @property
    def state(self) -> GroupState:
        return self._state

    def transition_to(self, new_state: GroupState) -> bool:
        if new_state not in VALID_TRANSITIONS.get(self._state, set()):
            return False
        old_state = self._state
        self._state = new_state
        for listener in self._state_change_listeners:
            listener(old_state, new_state)
        return True

    def add_listener(self, listener: Callable[[GroupState, GroupState], None]) -> None:
        self._state_change_listeners.append(listener)

    def is_in(self, *states: GroupState) -> bool:
        return self._state in states


class ConsumerGroup:
    def __init__(
        self,
        group_id: str,
        session_timeout_ms: int = 30000,
        rebalance_timeout_ms: int = 60000,
        heartbeat_interval_ms: int = 3000,
    ):
        self._group_id = group_id
        self._session_timeout_ms = session_timeout_ms
        self._rebalance_timeout_ms = rebalance_timeout_ms
        self._heartbeat_interval_ms = heartbeat_interval_ms
        self._state_machine = GroupStateMachine()
        self._members: dict[str, GroupMember] = {}
        self._leader_id: Optional[str] = None
        self._generation_id: int = 0
        self._coordinator_connection: Optional[Any] = None
        self._my_member_id: Optional[str] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._expiry_task: Optional[asyncio.Task] = None
        self._pending_join: dict[str, asyncio.Future] = {}
        self._rebalance_callback: Optional[Callable[[], Awaitable[None]]] = None
        self._lock = asyncio.Lock()

    @property
    def group_id(self) -> str:
        return self._group_id

    @property
    def state(self) -> GroupState:
        return self._state_machine.state

    @property
    def generation_id(self) -> int:
        return self._generation_id

    @property
    def leader_id(self) -> Optional[str]:
        return self._leader_id

    @property
    def my_member_id(self) -> Optional[str]:
        return self._my_member_id

    @property
    def member_count(self) -> int:
        return len(self._members)

    @property
    def members(self) -> dict[str, GroupMember]:
        return dict(self._members)

    def set_coordinator(self, connection: Any) -> None:
        self._coordinator_connection = connection

    def set_rebalance_callback(self, callback: Callable[[], Awaitable[None]]) -> None:
        self._rebalance_callback = callback

    async def join(
        self,
        client_id: str,
        host: str,
        topics: list[str],
    ) -> str:
        async with self._lock:
            member_id = f"{client_id}-{uuid.uuid4().hex[:12]}"

            member = GroupMember(
                member_id=member_id,
                client_id=client_id,
                host=host,
                session_timeout_ms=self._session_timeout_ms,
                rebalance_timeout_ms=self._rebalance_timeout_ms,
                subscribed_topics=topics,
            )

            self._members[member_id] = member
            self._my_member_id = member_id

            if self._leader_id is None:
                self._leader_id = member_id

            if self._state_machine.is_in(GroupState.EMPTY):
                self._state_machine.transition_to(GroupState.PREPARING_REBALANCE)

            if self._coordinator_connection is not None:
                await self._send_join_request(member)

            return member_id

    async def _send_join_request(self, member: GroupMember) -> None:
        parts: list[bytes] = []
        gid_bytes = self._group_id.encode("utf-8")
        parts.append(struct.pack("!H", len(gid_bytes)))
        parts.append(gid_bytes)
        parts.append(struct.pack("!ii", self._session_timeout_ms, self._rebalance_timeout_ms))
        parts.append(member.serialize_subscription())

        payload = b"".join(parts)
        try:
            response = await self._coordinator_connection.send_frame(
                FrameType.JOIN_GROUP, payload
            )
            self._handle_join_response(response)
        except Exception:
            pass

    def _handle_join_response(self, response: Frame) -> None:
        if len(response.payload) < 8:
            return

        try:
            pos = 0
            gen_id = struct.unpack("!i", response.payload[pos:pos + 4])[0]
            pos += 4

            leader_len = struct.unpack("!H", response.payload[pos:pos + 2])[0]
            pos += 2
            leader = response.payload[pos:pos + leader_len].decode("utf-8")
            pos += leader_len

            member_len = struct.unpack("!H", response.payload[pos:pos + 2])[0]
            pos += 2
            member_id = response.payload[pos:pos + member_len].decode("utf-8")
            pos += member_len

            self._generation_id = gen_id
            self._leader_id = leader
            self._my_member_id = member_id

            self._state_machine.transition_to(GroupState.COMPLETING_REBALANCE)
        except (struct.error, IndexError):
            pass

    async def sync(self, assignments: dict[str, list[TopicPartition]]) -> None:
        async with self._lock:
            for member_id, partitions in assignments.items():
                member = self._members.get(member_id)
                if member is not None:
                    member.assignment = partitions

            self._state_machine.transition_to(GroupState.STABLE)
            self._generation_id += 1

            if self._coordinator_connection is not None:
                await self._send_sync_request(assignments)

            self._start_heartbeat()
            self._start_expiry_check()

    async def _send_sync_request(
        self, assignments: dict[str, list[TopicPartition]]
    ) -> None:
        parts: list[bytes] = []
        gid_bytes = self._group_id.encode("utf-8")
        parts.append(struct.pack("!H", len(gid_bytes)))
        parts.append(gid_bytes)
        parts.append(struct.pack("!iI", self._generation_id, len(assignments)))

        for member_id, tps in assignments.items():
            mid_bytes = member_id.encode("utf-8")
            parts.append(struct.pack("!H", len(mid_bytes)))
            parts.append(mid_bytes)
            parts.append(struct.pack("!I", len(tps)))
            for topic, partition in tps:
                tb = topic.encode("utf-8")
                parts.append(struct.pack("!H", len(tb)))
                parts.append(tb)
                parts.append(struct.pack("!i", partition))

        payload = b"".join(parts)
        try:
            await self._coordinator_connection.send_frame(
                FrameType.SYNC_GROUP, payload
            )
        except Exception:
            pass

    async def leave(self, member_id: Optional[str] = None) -> None:
        async with self._lock:
            mid = member_id or self._my_member_id
            if mid is None:
                return

            self._members.pop(mid, None)

            if self._coordinator_connection is not None:
                await self._send_leave_request(mid)

            if mid == self._my_member_id:
                self._stop_heartbeat()
                self._stop_expiry_check()
                self._my_member_id = None

            if not self._members:
                self._state_machine.transition_to(GroupState.DEAD)
                self._leader_id = None
                self._generation_id = 0
            elif mid == self._leader_id:
                self._leader_id = next(iter(self._members))
                await self._trigger_rebalance()

    async def _send_leave_request(self, member_id: str) -> None:
        parts: list[bytes] = []
        gid_bytes = self._group_id.encode("utf-8")
        parts.append(struct.pack("!H", len(gid_bytes)))
        parts.append(gid_bytes)
        mid_bytes = member_id.encode("utf-8")
        parts.append(struct.pack("!H", len(mid_bytes)))
        parts.append(mid_bytes)

        payload = b"".join(parts)
        try:
            await self._coordinator_connection.send_frame(
                FrameType.LEAVE_GROUP, payload
            )
        except Exception:
            pass

    async def handle_heartbeat(self, member_id: str) -> bool:
        async with self._lock:
            member = self._members.get(member_id)
            if member is None:
                return False

            member.update_heartbeat()
            return True

    def _start_heartbeat(self) -> None:
        if self._heartbeat_task is None or self._heartbeat_task.done():
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    def _stop_heartbeat(self) -> None:
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            self._heartbeat_task = None

    async def _heartbeat_loop(self) -> None:
        try:
            while self._state_machine.is_in(GroupState.STABLE, GroupState.COMPLETING_REBALANCE):
                await asyncio.sleep(self._heartbeat_interval_ms / 1000.0)

                if self._my_member_id is not None and self._coordinator_connection is not None:
                    await self._send_heartbeat()
        except asyncio.CancelledError:
            pass

    async def _send_heartbeat(self) -> None:
        parts: list[bytes] = []
        gid_bytes = self._group_id.encode("utf-8")
        parts.append(struct.pack("!H", len(gid_bytes)))
        parts.append(gid_bytes)
        parts.append(struct.pack("!i", self._generation_id))
        mid_bytes = self._my_member_id.encode("utf-8")
        parts.append(struct.pack("!H", len(mid_bytes)))
        parts.append(mid_bytes)

        payload = b"".join(parts)
        try:
            response = await self._coordinator_connection.send_frame(
                FrameType.HEARTBEAT, payload
            )
            if response.command_type == FrameType.ERROR:
                await self._trigger_rebalance()
        except Exception:
            pass

    def _start_expiry_check(self) -> None:
        if self._expiry_task is None or self._expiry_task.done():
            self._expiry_task = asyncio.create_task(self._expiry_check_loop())

    def _stop_expiry_check(self) -> None:
        if self._expiry_task is not None:
            self._expiry_task.cancel()
            self._expiry_task = None

    async def _expiry_check_loop(self) -> None:
        try:
            while self._state_machine.is_in(GroupState.STABLE):
                await asyncio.sleep(self._session_timeout_ms / 2000.0)

                expired: list[str] = []
                for mid, member in self._members.items():
                    if member.is_expired:
                        expired.append(mid)

                if expired:
                    for mid in expired:
                        self._members.pop(mid, None)
                    await self._trigger_rebalance()
        except asyncio.CancelledError:
            pass

    async def _trigger_rebalance(self) -> None:
        if self._state_machine.is_in(GroupState.DEAD):
            return

        if not self._members:
            self._state_machine.transition_to(GroupState.DEAD)
            return

        self._state_machine.transition_to(GroupState.PREPARING_REBALANCE)
        if self._rebalance_callback is not None:
            try:
                await self._rebalance_callback()
            except Exception:
                pass

    def get_subscribed_topics(self) -> set[str]:
        topics: set[str] = set()
        for member in self._members.values():
            topics.update(member.subscribed_topics)
        return topics

    def get_member_subscriptions(self) -> list[tuple[str, list[str]]]:
        return [
            (m.member_id, m.subscribed_topics)
            for m in self._members.values()
        ]

    def is_leader(self) -> bool:
        return self._my_member_id is not None and self._my_member_id == self._leader_id
