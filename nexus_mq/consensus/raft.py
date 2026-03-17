from __future__ import annotations

import asyncio
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any, Optional, List, Dict, Callable, Awaitable, Tuple

from .log import RaftLog, LogEntry
from .election import (
    ElectionManager,
    ElectionState,
    VoteRequest,
    VoteResponse,
)
from .state_machine import StateMachine


class NodeState(Enum):
    FOLLOWER = auto()
    CANDIDATE = auto()
    LEADER = auto()


@dataclass
class AppendEntriesRequest:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: List[LogEntry]
    leader_commit: int


@dataclass
class AppendEntriesResponse:
    term: int
    success: bool
    responder_id: str
    match_index: int = 0
    conflict_index: int = 0
    conflict_term: int = 0


@dataclass
class PeerState:
    peer_id: str
    next_index: int = 1
    match_index: int = 0
    last_rpc_time: float = 0.0
    vote_granted: bool = False
    is_alive: bool = True
    inflight: bool = False


class Transport(ABC):
    @abstractmethod
    async def send_vote_request(self, target: str, request: VoteRequest) -> Optional[VoteResponse]:
        ...

    @abstractmethod
    async def send_append_entries(
        self, target: str, request: AppendEntriesRequest
    ) -> Optional[AppendEntriesResponse]:
        ...

    @abstractmethod
    async def send_timeout_now(self, target: str) -> bool:
        ...


class InMemoryTransport(Transport):
    def __init__(self):
        self._nodes: Dict[str, "RaftNode"] = {}

    def register(self, node: "RaftNode") -> None:
        self._nodes[node.node_id] = node

    def unregister(self, node_id: str) -> None:
        self._nodes.pop(node_id, None)

    async def send_vote_request(self, target: str, request: VoteRequest) -> Optional[VoteResponse]:
        node = self._nodes.get(target)
        if node is None:
            return None
        return await node.handle_vote_request(request)

    async def send_append_entries(
        self, target: str, request: AppendEntriesRequest
    ) -> Optional[AppendEntriesResponse]:
        node = self._nodes.get(target)
        if node is None:
            return None
        return await node.handle_append_entries(request)

    async def send_timeout_now(self, target: str) -> bool:
        node = self._nodes.get(target)
        if node is None:
            return False
        await node.handle_timeout_now()
        return True


@dataclass
class ClientRequest:
    command: str
    data: Dict[str, Any]
    future: asyncio.Future


class RaftNode:
    def __init__(
        self,
        node_id: str,
        peers: List[str],
        transport: Transport,
        state_machine: StateMachine,
        log: Optional[RaftLog] = None,
        min_election_timeout_ms: float = 150.0,
        max_election_timeout_ms: float = 300.0,
        heartbeat_interval_ms: float = 50.0,
        pre_vote_enabled: bool = True,
    ):
        self._node_id = node_id
        self._peers = list(peers)
        self._transport = transport
        self._state_machine = state_machine
        self._log = log or RaftLog()
        self._state = NodeState.FOLLOWER
        self._current_term = 0
        self._leader_id: Optional[str] = None
        self._commit_index = 0
        self._last_applied = 0
        self._peer_states: Dict[str, PeerState] = {}
        self._heartbeat_interval = heartbeat_interval_ms / 1000.0
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._apply_task: Optional[asyncio.Task] = None
        self._running = False
        self._pending_requests: Dict[int, ClientRequest] = {}
        self._lock = asyncio.Lock()
        self._apply_event = asyncio.Event()

        cluster_size = len(peers) + 1
        self._election_mgr = ElectionManager(
            node_id=node_id,
            cluster_size=cluster_size,
            min_timeout_ms=min_election_timeout_ms,
            max_timeout_ms=max_election_timeout_ms,
            pre_vote_enabled=pre_vote_enabled,
        )
        self._election_mgr.set_callbacks(
            on_timeout=self._on_election_timeout,
            on_won=self._on_election_won,
            on_step_down=self._on_step_down,
        )

        for peer_id in peers:
            self._peer_states[peer_id] = PeerState(peer_id=peer_id)

    @property
    def node_id(self) -> str:
        return self._node_id

    @property
    def state(self) -> NodeState:
        return self._state

    @property
    def current_term(self) -> int:
        return self._current_term

    @property
    def leader_id(self) -> Optional[str]:
        return self._leader_id

    @property
    def commit_index(self) -> int:
        return self._commit_index

    @property
    def last_applied(self) -> int:
        return self._last_applied

    @property
    def is_leader(self) -> bool:
        return self._state == NodeState.LEADER

    @property
    def log(self) -> RaftLog:
        return self._log

    @property
    def cluster_size(self) -> int:
        return len(self._peers) + 1

    async def start(self) -> None:
        self._running = True
        self._apply_task = asyncio.get_event_loop().create_task(self._apply_loop())
        self._election_mgr.start()

    async def stop(self) -> None:
        self._running = False
        self._election_mgr.stop()
        if self._heartbeat_task and not self._heartbeat_task.done():
            self._heartbeat_task.cancel()
        if self._apply_task and not self._apply_task.done():
            self._apply_task.cancel()
        self._apply_event.set()
        for idx, req in list(self._pending_requests.items()):
            if not req.future.done():
                req.future.set_exception(RuntimeError("node stopped"))
        self._pending_requests.clear()

    async def _on_election_timeout(self) -> None:
        if self._state == NodeState.LEADER:
            return
        await self._start_election()

    async def _start_election(self) -> None:
        async with self._lock:
            if self._election_mgr._pre_vote_enabled:
                vote_req = self._election_mgr.begin_pre_vote(
                    self._current_term,
                    self._log.last_index,
                    self._log.last_term,
                )
                if vote_req is None:
                    return
                self._state = NodeState.CANDIDATE
                await self._broadcast_vote_request(vote_req)
            else:
                vote_req = self._election_mgr.begin_election(
                    self._current_term,
                    self._log.last_index,
                    self._log.last_term,
                )
                self._current_term = self._election_mgr.current_term
                self._state = NodeState.CANDIDATE
                self._leader_id = None
                await self._broadcast_vote_request(vote_req)

    async def _broadcast_vote_request(self, request: VoteRequest) -> None:
        tasks = []
        for peer_id in self._peers:
            tasks.append(self._send_vote_request_to_peer(peer_id, request))
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _send_vote_request_to_peer(self, peer_id: str, request: VoteRequest) -> None:
        try:
            response = await asyncio.wait_for(
                self._transport.send_vote_request(peer_id, request),
                timeout=self._heartbeat_interval * 2,
            )
        except (asyncio.TimeoutError, Exception):
            return

        if response is None:
            return

        async with self._lock:
            result = await self._election_mgr.handle_vote_response(response)
            if result is None:
                return

            if result.state == ElectionState.PRE_VOTE and result.won:
                real_req = self._election_mgr.begin_election(
                    self._current_term,
                    self._log.last_index,
                    self._log.last_term,
                )
                self._current_term = self._election_mgr.current_term
                self._leader_id = None
                await self._broadcast_vote_request(real_req)
            elif result.state == ElectionState.LOST:
                self._state = NodeState.FOLLOWER
                self._current_term = self._election_mgr.current_term

    async def _on_election_won(self, term: int) -> None:
        self._state = NodeState.LEADER
        self._leader_id = self._node_id
        self._current_term = term

        for peer_id, peer_state in self._peer_states.items():
            peer_state.next_index = self._log.last_index + 1
            peer_state.match_index = 0
            peer_state.inflight = False

        noop = LogEntry(index=0, term=self._current_term, command="noop", data={})
        self._log.append(noop)

        self._start_heartbeat()

    async def _on_step_down(self, new_term: int) -> None:
        self._state = NodeState.FOLLOWER
        self._current_term = new_term
        self._leader_id = None
        self._stop_heartbeat()
        for idx, req in list(self._pending_requests.items()):
            if not req.future.done():
                req.future.set_exception(RuntimeError("leadership lost"))
        self._pending_requests.clear()

    def _start_heartbeat(self) -> None:
        self._stop_heartbeat()
        loop = asyncio.get_event_loop()
        self._heartbeat_task = loop.create_task(self._heartbeat_loop())

    def _stop_heartbeat(self) -> None:
        if self._heartbeat_task and not self._heartbeat_task.done():
            self._heartbeat_task.cancel()
        self._heartbeat_task = None

    async def _heartbeat_loop(self) -> None:
        while self._running and self._state == NodeState.LEADER:
            tasks = []
            for peer_id in self._peers:
                tasks.append(self._send_append_entries_to_peer(peer_id))
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            try:
                await asyncio.sleep(self._heartbeat_interval)
            except asyncio.CancelledError:
                break

    async def _send_append_entries_to_peer(self, peer_id: str) -> None:
        peer = self._peer_states.get(peer_id)
        if peer is None or peer.inflight:
            return

        prev_log_index = peer.next_index - 1
        prev_log_term = self._log.term_at(prev_log_index)
        if prev_log_term == -1:
            prev_log_term = 0

        entries = self._log.entries_after(prev_log_index)
        batch_size = 100
        entries = entries[:batch_size]

        request = AppendEntriesRequest(
            term=self._current_term,
            leader_id=self._node_id,
            prev_log_index=prev_log_index,
            prev_log_term=prev_log_term,
            entries=entries,
            leader_commit=self._commit_index,
        )

        peer.inflight = True
        try:
            response = await asyncio.wait_for(
                self._transport.send_append_entries(peer_id, request),
                timeout=self._heartbeat_interval * 3,
            )
        except (asyncio.TimeoutError, Exception):
            peer.inflight = False
            peer.is_alive = False
            return
        finally:
            peer.inflight = False

        if response is None:
            peer.is_alive = False
            return

        peer.is_alive = True
        peer.last_rpc_time = time.monotonic()

        async with self._lock:
            if response.term > self._current_term:
                await self._election_mgr.step_down_if_higher_term(response.term)
                await self._on_step_down(response.term)
                return

            if self._state != NodeState.LEADER:
                return

            if response.success:
                if entries:
                    peer.match_index = entries[-1].index
                    peer.next_index = peer.match_index + 1
                else:
                    peer.match_index = max(peer.match_index, prev_log_index)
                self._advance_commit_index()
            else:
                if response.conflict_term > 0:
                    found = False
                    for i in range(self._log.last_index, 0, -1):
                        if self._log.term_at(i) == response.conflict_term:
                            peer.next_index = i + 1
                            found = True
                            break
                    if not found:
                        peer.next_index = max(1, response.conflict_index)
                elif response.conflict_index > 0:
                    peer.next_index = response.conflict_index
                else:
                    peer.next_index = max(1, peer.next_index - 1)

    def _advance_commit_index(self) -> None:
        for n in range(self._log.last_index, self._commit_index, -1):
            if self._log.term_at(n) != self._current_term:
                continue
            match_count = 1
            for peer in self._peer_states.values():
                if peer.match_index >= n:
                    match_count += 1
            if match_count >= (self.cluster_size // 2) + 1:
                self._commit_index = n
                self._apply_event.set()
                self._resolve_pending(n)
                break

    def _resolve_pending(self, through_index: int) -> None:
        resolved = []
        for idx, req in self._pending_requests.items():
            if idx <= through_index and not req.future.done():
                req.future.set_result(True)
                resolved.append(idx)
        for idx in resolved:
            del self._pending_requests[idx]

    async def handle_vote_request(self, request: VoteRequest) -> VoteResponse:
        async with self._lock:
            if request.term > self._current_term and not request.is_pre_vote:
                stepped = await self._election_mgr.step_down_if_higher_term(request.term)
                if stepped:
                    self._state = NodeState.FOLLOWER
                    self._current_term = request.term
                    self._leader_id = None
                    self._stop_heartbeat()

            response = self._election_mgr.handle_vote_request(
                request,
                self._log.last_index,
                self._log.last_term,
            )

            if response.vote_granted and not request.is_pre_vote:
                self._election_mgr.reset_timer()

            return response

    async def handle_append_entries(self, request: AppendEntriesRequest) -> AppendEntriesResponse:
        async with self._lock:
            if request.term < self._current_term:
                return AppendEntriesResponse(
                    term=self._current_term,
                    success=False,
                    responder_id=self._node_id,
                )

            if request.term > self._current_term:
                self._current_term = request.term
                self._election_mgr.set_term(request.term)
                self._state = NodeState.FOLLOWER
                self._leader_id = request.leader_id
                self._stop_heartbeat()
            elif request.term == self._current_term:
                if self._state == NodeState.CANDIDATE:
                    self._state = NodeState.FOLLOWER
                self._leader_id = request.leader_id

            self._election_mgr.reset_timer()

            if request.prev_log_index > 0:
                if not self._log.matches(request.prev_log_index, request.prev_log_term):
                    conflict_term = self._log.term_at(request.prev_log_index)
                    conflict_index = request.prev_log_index
                    if conflict_term > 0:
                        for i in range(1, request.prev_log_index + 1):
                            if self._log.term_at(i) == conflict_term:
                                conflict_index = i
                                break
                    return AppendEntriesResponse(
                        term=self._current_term,
                        success=False,
                        responder_id=self._node_id,
                        conflict_index=conflict_index,
                        conflict_term=max(0, conflict_term),
                    )

            if request.entries:
                success = self._log.apply_entries(
                    request.prev_log_index,
                    request.prev_log_term,
                    request.entries,
                )
                if not success:
                    return AppendEntriesResponse(
                        term=self._current_term,
                        success=False,
                        responder_id=self._node_id,
                    )

            if request.leader_commit > self._commit_index:
                last_new_entry = request.entries[-1].index if request.entries else request.prev_log_index
                self._commit_index = min(request.leader_commit, max(last_new_entry, self._log.last_index))
                self._apply_event.set()

            match_index = request.entries[-1].index if request.entries else request.prev_log_index
            return AppendEntriesResponse(
                term=self._current_term,
                success=True,
                responder_id=self._node_id,
                match_index=match_index,
            )

    async def handle_timeout_now(self) -> None:
        self._election_mgr.reset_timer()
        await self._start_election()

    async def submit(self, command: str, data: Dict[str, Any]) -> asyncio.Future:
        async with self._lock:
            if self._state != NodeState.LEADER:
                future: asyncio.Future = asyncio.get_event_loop().create_future()
                future.set_exception(RuntimeError(f"not leader, leader is {self._leader_id}"))
                return future

            entry = LogEntry(
                index=0,
                term=self._current_term,
                command=command,
                data=data,
            )
            self._log.append(entry)

            future = asyncio.get_event_loop().create_future()
            self._pending_requests[entry.index] = ClientRequest(
                command=command,
                data=data,
                future=future,
            )

            if self.cluster_size == 1:
                self._commit_index = entry.index
                self._apply_event.set()
                if not future.done():
                    future.set_result(True)
                del self._pending_requests[entry.index]

            return future

    async def _apply_loop(self) -> None:
        while self._running:
            try:
                await self._apply_event.wait()
                self._apply_event.clear()
            except asyncio.CancelledError:
                break

            while self._last_applied < self._commit_index:
                self._last_applied += 1
                entry = self._log.get(self._last_applied)
                if entry and entry.command != "noop":
                    try:
                        self._state_machine.apply(entry)
                    except Exception:
                        pass

    async def transfer_leadership(self, target_id: str) -> bool:
        if self._state != NodeState.LEADER:
            return False
        if target_id not in self._peer_states:
            return False

        self._election_mgr.initiate_transfer(target_id)

        peer = self._peer_states[target_id]
        if peer.match_index < self._log.last_index:
            await self._send_append_entries_to_peer(target_id)

        success = await self._transport.send_timeout_now(target_id)
        self._election_mgr.complete_transfer()
        return success

    def add_peer(self, peer_id: str) -> None:
        if peer_id not in self._peer_states and peer_id != self._node_id:
            self._peers.append(peer_id)
            self._peer_states[peer_id] = PeerState(
                peer_id=peer_id,
                next_index=self._log.last_index + 1,
            )
            self._election_mgr.update_cluster_size(self.cluster_size)

    def remove_peer(self, peer_id: str) -> None:
        if peer_id in self._peer_states:
            self._peers.remove(peer_id)
            del self._peer_states[peer_id]
            self._election_mgr.update_cluster_size(self.cluster_size)
            if self._state == NodeState.LEADER:
                self._advance_commit_index()

    def get_peer_state(self, peer_id: str) -> Optional[PeerState]:
        return self._peer_states.get(peer_id)

    def get_status(self) -> Dict[str, Any]:
        return {
            "node_id": self._node_id,
            "state": self._state.name,
            "term": self._current_term,
            "leader_id": self._leader_id,
            "commit_index": self._commit_index,
            "last_applied": self._last_applied,
            "log_length": self._log.length,
            "last_log_index": self._log.last_index,
            "last_log_term": self._log.last_term,
            "peers": {
                pid: {
                    "next_index": ps.next_index,
                    "match_index": ps.match_index,
                    "is_alive": ps.is_alive,
                }
                for pid, ps in self._peer_states.items()
            },
        }

    async def create_snapshot(self) -> Optional[Tuple[int, int, bytes]]:
        if self._last_applied == 0:
            return None
        snapshot_data = self._state_machine.snapshot()
        snapshot_index = self._last_applied
        snapshot_term = self._log.term_at(snapshot_index)
        self._log.compact(snapshot_index, snapshot_term)
        return (snapshot_index, snapshot_term, snapshot_data)

    async def restore_snapshot(self, index: int, term: int, data: bytes) -> None:
        async with self._lock:
            self._state_machine.restore(data)
            self._log.compact(index, term)
            self._last_applied = index
            self._commit_index = max(self._commit_index, index)
