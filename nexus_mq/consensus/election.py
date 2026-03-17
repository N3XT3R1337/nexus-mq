from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Optional, Dict, Set, Callable, Awaitable, Any


class ElectionState(Enum):
    IDLE = auto()
    PRE_VOTE = auto()
    VOTING = auto()
    WON = auto()
    LOST = auto()


@dataclass
class VoteRequest:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int
    is_pre_vote: bool = False


@dataclass
class VoteResponse:
    term: int
    vote_granted: bool
    voter_id: str
    is_pre_vote: bool = False


@dataclass
class ElectionResult:
    term: int
    won: bool
    votes_received: int
    votes_needed: int
    state: ElectionState = ElectionState.IDLE


class ElectionTimer:
    def __init__(
        self,
        min_timeout_ms: float = 150.0,
        max_timeout_ms: float = 300.0,
        on_timeout: Optional[Callable[[], Awaitable[None]]] = None,
    ):
        self._min_timeout = min_timeout_ms / 1000.0
        self._max_timeout = max_timeout_ms / 1000.0
        self._on_timeout = on_timeout
        self._task: Optional[asyncio.Task] = None
        self._running = False
        self._last_reset: float = 0.0

    def _random_timeout(self) -> float:
        return random.uniform(self._min_timeout, self._max_timeout)

    async def _timer_loop(self) -> None:
        while self._running:
            timeout = self._random_timeout()
            self._last_reset = time.monotonic()
            try:
                await asyncio.sleep(timeout)
                if self._running and self._on_timeout:
                    await self._on_timeout()
            except asyncio.CancelledError:
                break

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        loop = asyncio.get_event_loop()
        self._task = loop.create_task(self._timer_loop())

    def stop(self) -> None:
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
        self._task = None

    def reset(self) -> None:
        was_running = self._running
        self.stop()
        if was_running:
            self.start()

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def time_since_reset(self) -> float:
        if self._last_reset == 0:
            return 0.0
        return time.monotonic() - self._last_reset


class VoteTracker:
    def __init__(self, cluster_size: int):
        self._cluster_size = cluster_size
        self._votes_granted: Set[str] = set()
        self._votes_denied: Set[str] = set()
        self._quorum = (cluster_size // 2) + 1

    @property
    def quorum(self) -> int:
        return self._quorum

    @property
    def votes_granted(self) -> int:
        return len(self._votes_granted)

    @property
    def votes_denied(self) -> int:
        return len(self._votes_denied)

    @property
    def votes_total(self) -> int:
        return len(self._votes_granted) + len(self._votes_denied)

    def record_vote(self, voter_id: str, granted: bool) -> None:
        if granted:
            self._votes_granted.add(voter_id)
            self._votes_denied.discard(voter_id)
        else:
            self._votes_denied.add(voter_id)
            self._votes_granted.discard(voter_id)

    def has_quorum(self) -> bool:
        return len(self._votes_granted) >= self._quorum

    def is_defeated(self) -> bool:
        remaining = self._cluster_size - self.votes_total
        return len(self._votes_granted) + remaining < self._quorum

    def reset(self) -> None:
        self._votes_granted.clear()
        self._votes_denied.clear()

    def voters_granted(self) -> Set[str]:
        return set(self._votes_granted)


class ElectionManager:
    def __init__(
        self,
        node_id: str,
        cluster_size: int,
        min_timeout_ms: float = 150.0,
        max_timeout_ms: float = 300.0,
        pre_vote_enabled: bool = True,
    ):
        self._node_id = node_id
        self._cluster_size = cluster_size
        self._pre_vote_enabled = pre_vote_enabled
        self._state = ElectionState.IDLE
        self._current_term = 0
        self._voted_for: Optional[str] = None
        self._vote_tracker: Optional[VoteTracker] = None
        self._pre_vote_tracker: Optional[VoteTracker] = None
        self._on_election_timeout: Optional[Callable[[], Awaitable[None]]] = None
        self._on_election_won: Optional[Callable[[int], Awaitable[None]]] = None
        self._on_step_down: Optional[Callable[[int], Awaitable[None]]] = None
        self._transfer_target: Optional[str] = None
        self._timer = ElectionTimer(
            min_timeout_ms=min_timeout_ms,
            max_timeout_ms=max_timeout_ms,
            on_timeout=self._handle_timeout,
        )

    @property
    def state(self) -> ElectionState:
        return self._state

    @property
    def current_term(self) -> int:
        return self._current_term

    @property
    def voted_for(self) -> Optional[str]:
        return self._voted_for

    def set_callbacks(
        self,
        on_timeout: Optional[Callable[[], Awaitable[None]]] = None,
        on_won: Optional[Callable[[int], Awaitable[None]]] = None,
        on_step_down: Optional[Callable[[int], Awaitable[None]]] = None,
    ) -> None:
        self._on_election_timeout = on_timeout
        self._on_election_won = on_won
        self._on_step_down = on_step_down

    def start(self) -> None:
        self._timer.start()

    def stop(self) -> None:
        self._timer.stop()
        self._state = ElectionState.IDLE

    def reset_timer(self) -> None:
        self._timer.reset()

    async def _handle_timeout(self) -> None:
        if self._on_election_timeout:
            await self._on_election_timeout()

    def update_cluster_size(self, size: int) -> None:
        self._cluster_size = size

    def begin_pre_vote(self, term: int, last_log_index: int, last_log_term: int) -> Optional[VoteRequest]:
        if not self._pre_vote_enabled:
            return self.begin_election(term, last_log_index, last_log_term)
        self._state = ElectionState.PRE_VOTE
        self._pre_vote_tracker = VoteTracker(self._cluster_size)
        self._pre_vote_tracker.record_vote(self._node_id, True)
        return VoteRequest(
            term=term + 1,
            candidate_id=self._node_id,
            last_log_index=last_log_index,
            last_log_term=last_log_term,
            is_pre_vote=True,
        )

    def begin_election(self, term: int, last_log_index: int, last_log_term: int) -> VoteRequest:
        self._current_term = term + 1
        self._voted_for = self._node_id
        self._state = ElectionState.VOTING
        self._vote_tracker = VoteTracker(self._cluster_size)
        self._vote_tracker.record_vote(self._node_id, True)
        self._timer.reset()
        return VoteRequest(
            term=self._current_term,
            candidate_id=self._node_id,
            last_log_index=last_log_index,
            last_log_term=last_log_term,
            is_pre_vote=False,
        )

    async def handle_vote_response(self, response: VoteResponse) -> Optional[ElectionResult]:
        if response.is_pre_vote:
            return await self._handle_pre_vote_response(response)
        return await self._handle_real_vote_response(response)

    async def _handle_pre_vote_response(self, response: VoteResponse) -> Optional[ElectionResult]:
        if self._state != ElectionState.PRE_VOTE or self._pre_vote_tracker is None:
            return None
        if response.term > self._current_term:
            await self._step_down(response.term)
            return ElectionResult(
                term=response.term,
                won=False,
                votes_received=0,
                votes_needed=self._pre_vote_tracker.quorum,
                state=ElectionState.LOST,
            )
        self._pre_vote_tracker.record_vote(response.voter_id, response.vote_granted)
        if self._pre_vote_tracker.has_quorum():
            return ElectionResult(
                term=self._current_term,
                won=True,
                votes_received=self._pre_vote_tracker.votes_granted,
                votes_needed=self._pre_vote_tracker.quorum,
                state=ElectionState.PRE_VOTE,
            )
        if self._pre_vote_tracker.is_defeated():
            self._state = ElectionState.LOST
            return ElectionResult(
                term=self._current_term,
                won=False,
                votes_received=self._pre_vote_tracker.votes_granted,
                votes_needed=self._pre_vote_tracker.quorum,
                state=ElectionState.LOST,
            )
        return None

    async def _handle_real_vote_response(self, response: VoteResponse) -> Optional[ElectionResult]:
        if self._state != ElectionState.VOTING or self._vote_tracker is None:
            return None
        if response.term > self._current_term:
            await self._step_down(response.term)
            return ElectionResult(
                term=response.term,
                won=False,
                votes_received=0,
                votes_needed=self._vote_tracker.quorum,
                state=ElectionState.LOST,
            )
        self._vote_tracker.record_vote(response.voter_id, response.vote_granted)
        if self._vote_tracker.has_quorum():
            self._state = ElectionState.WON
            if self._on_election_won:
                await self._on_election_won(self._current_term)
            return ElectionResult(
                term=self._current_term,
                won=True,
                votes_received=self._vote_tracker.votes_granted,
                votes_needed=self._vote_tracker.quorum,
                state=ElectionState.WON,
            )
        if self._vote_tracker.is_defeated():
            self._state = ElectionState.LOST
            return ElectionResult(
                term=self._current_term,
                won=False,
                votes_received=self._vote_tracker.votes_granted,
                votes_needed=self._vote_tracker.quorum,
                state=ElectionState.LOST,
            )
        return None

    def handle_vote_request(
        self, request: VoteRequest, local_last_index: int, local_last_term: int
    ) -> VoteResponse:
        if request.is_pre_vote:
            log_ok = (
                request.last_log_term > local_last_term
                or (request.last_log_term == local_last_term and request.last_log_index >= local_last_index)
            )
            grant = request.term > self._current_term and log_ok
            return VoteResponse(
                term=self._current_term,
                vote_granted=grant,
                voter_id=self._node_id,
                is_pre_vote=True,
            )

        if request.term > self._current_term:
            self._current_term = request.term
            self._voted_for = None
            self._state = ElectionState.IDLE

        if request.term < self._current_term:
            return VoteResponse(
                term=self._current_term,
                vote_granted=False,
                voter_id=self._node_id,
            )

        log_ok = (
            request.last_log_term > local_last_term
            or (request.last_log_term == local_last_term and request.last_log_index >= local_last_index)
        )

        vote_available = self._voted_for is None or self._voted_for == request.candidate_id

        grant = log_ok and vote_available
        if grant:
            self._voted_for = request.candidate_id
            self._timer.reset()

        return VoteResponse(
            term=self._current_term,
            vote_granted=grant,
            voter_id=self._node_id,
        )

    async def _step_down(self, new_term: int) -> None:
        self._current_term = new_term
        self._voted_for = None
        self._state = ElectionState.IDLE
        self._vote_tracker = None
        self._pre_vote_tracker = None
        self._timer.reset()
        if self._on_step_down:
            await self._on_step_down(new_term)

    async def step_down_if_higher_term(self, term: int) -> bool:
        if term > self._current_term:
            await self._step_down(term)
            return True
        return False

    def initiate_transfer(self, target_id: str) -> None:
        self._transfer_target = target_id

    def cancel_transfer(self) -> None:
        self._transfer_target = None

    @property
    def transfer_target(self) -> Optional[str]:
        return self._transfer_target

    def is_transfer_in_progress(self) -> bool:
        return self._transfer_target is not None

    def complete_transfer(self) -> None:
        self._transfer_target = None
        self._state = ElectionState.IDLE

    def set_term(self, term: int) -> None:
        self._current_term = term
        self._voted_for = None
