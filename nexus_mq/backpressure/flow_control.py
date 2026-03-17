import asyncio
import time
import threading
from enum import Enum
from dataclasses import dataclass, field
from typing import Dict, Optional, Set, Callable, Awaitable, Tuple


class FlowControlState(Enum):
    OPEN = "open"
    THROTTLED = "throttled"
    BLOCKED = "blocked"


@dataclass
class FlowControlConfig:
    high_watermark: float = 0.8
    low_watermark: float = 0.5
    max_buffer_size: int = 100000
    credit_initial: int = 1000
    credit_refill_rate: int = 100
    credit_refill_interval: float = 0.1
    window_size: int = 5000
    window_slide_interval: float = 1.0
    backoff_base_ms: float = 10.0
    backoff_max_ms: float = 5000.0
    backoff_multiplier: float = 2.0


@dataclass
class PartitionFlowState:
    topic: str
    partition: int
    state: FlowControlState = FlowControlState.OPEN
    buffer_size: int = 0
    credits_remaining: int = 1000
    is_paused: bool = False
    last_state_change: float = field(default_factory=time.monotonic)
    current_backoff_ms: float = 0.0
    window_message_count: int = 0
    window_start_time: float = field(default_factory=time.monotonic)
    total_throttle_time: float = 0.0
    throttle_count: int = 0


class FlowController:
    def __init__(self, config: Optional[FlowControlConfig] = None):
        self._config = config or FlowControlConfig()
        self._partition_states: Dict[Tuple[str, int], PartitionFlowState] = {}
        self._lock = threading.Lock()
        self._state_change_event = asyncio.Event()
        self._listeners: list[Callable[[str, int, FlowControlState], Awaitable[None]]] = []
        self._paused_partitions: Set[Tuple[str, int]] = set()
        self._producer_credits: Dict[str, int] = {}
        self._producer_locks: Dict[str, asyncio.Event] = {}
        self._running = False
        self._refill_task: Optional[asyncio.Task] = None
        self._window_task: Optional[asyncio.Task] = None

    def _get_or_create_state(self, topic: str, partition: int) -> PartitionFlowState:
        key = (topic, partition)
        if key not in self._partition_states:
            self._partition_states[key] = PartitionFlowState(
                topic=topic,
                partition=partition,
                credits_remaining=self._config.credit_initial,
            )
        return self._partition_states[key]

    async def start(self) -> None:
        self._running = True
        self._refill_task = asyncio.ensure_future(self._credit_refill_loop())
        self._window_task = asyncio.ensure_future(self._window_slide_loop())

    async def stop(self) -> None:
        self._running = False
        if self._refill_task:
            self._refill_task.cancel()
            try:
                await self._refill_task
            except asyncio.CancelledError:
                pass
        if self._window_task:
            self._window_task.cancel()
            try:
                await self._window_task
            except asyncio.CancelledError:
                pass

    def add_listener(self, listener: Callable[[str, int, FlowControlState], Awaitable[None]]) -> None:
        self._listeners.append(listener)

    def remove_listener(self, listener: Callable[[str, int, FlowControlState], Awaitable[None]]) -> None:
        self._listeners.remove(listener)

    async def _notify_listeners(self, topic: str, partition: int, state: FlowControlState) -> None:
        for listener in self._listeners:
            try:
                await listener(topic, partition, state)
            except Exception:
                pass

    async def record_produce(self, topic: str, partition: int, count: int = 1) -> FlowControlState:
        with self._lock:
            ps = self._get_or_create_state(topic, partition)
            ps.buffer_size += count
            ps.window_message_count += count
            old_state = ps.state
            ps.state = self._compute_state(ps)
            if ps.state != old_state:
                ps.last_state_change = time.monotonic()
                if ps.state == FlowControlState.THROTTLED:
                    ps.throttle_count += 1
        if ps.state != old_state:
            await self._notify_listeners(topic, partition, ps.state)
            self._state_change_event.set()
            self._state_change_event.clear()
        return ps.state

    async def record_consume(self, topic: str, partition: int, count: int = 1) -> FlowControlState:
        with self._lock:
            ps = self._get_or_create_state(topic, partition)
            ps.buffer_size = max(0, ps.buffer_size - count)
            old_state = ps.state
            ps.state = self._compute_state(ps)
            if ps.state != old_state:
                ps.last_state_change = time.monotonic()
                if old_state in (FlowControlState.THROTTLED, FlowControlState.BLOCKED):
                    elapsed = time.monotonic() - ps.last_state_change
                    ps.total_throttle_time += elapsed
        if ps.state != old_state:
            await self._notify_listeners(topic, partition, ps.state)
            self._state_change_event.set()
            self._state_change_event.clear()
        return ps.state

    def _compute_state(self, ps: PartitionFlowState) -> FlowControlState:
        fill_ratio = ps.buffer_size / self._config.max_buffer_size if self._config.max_buffer_size > 0 else 0.0
        if fill_ratio >= 1.0 or ps.credits_remaining <= 0:
            return FlowControlState.BLOCKED
        if fill_ratio >= self._config.high_watermark:
            return FlowControlState.THROTTLED
        if ps.state == FlowControlState.THROTTLED and fill_ratio > self._config.low_watermark:
            return FlowControlState.THROTTLED
        return FlowControlState.OPEN

    async def acquire_credits(self, topic: str, partition: int, permits: int = 1, timeout: Optional[float] = None) -> bool:
        deadline = time.monotonic() + timeout if timeout else None
        while True:
            with self._lock:
                ps = self._get_or_create_state(topic, partition)
                if ps.credits_remaining >= permits:
                    ps.credits_remaining -= permits
                    return True
            if deadline and time.monotonic() >= deadline:
                return False
            await asyncio.sleep(min(0.01, self._config.credit_refill_interval))

    def return_credits(self, topic: str, partition: int, permits: int = 1) -> None:
        with self._lock:
            ps = self._get_or_create_state(topic, partition)
            ps.credits_remaining = min(self._config.credit_initial, ps.credits_remaining + permits)
            old_state = ps.state
            ps.state = self._compute_state(ps)

    async def pause_partition(self, topic: str, partition: int) -> None:
        key = (topic, partition)
        with self._lock:
            self._paused_partitions.add(key)
            ps = self._get_or_create_state(topic, partition)
            ps.is_paused = True
            ps.state = FlowControlState.BLOCKED
            ps.last_state_change = time.monotonic()
        await self._notify_listeners(topic, partition, FlowControlState.BLOCKED)

    async def resume_partition(self, topic: str, partition: int) -> None:
        key = (topic, partition)
        with self._lock:
            self._paused_partitions.discard(key)
            ps = self._get_or_create_state(topic, partition)
            ps.is_paused = False
            ps.state = self._compute_state(ps)
            ps.last_state_change = time.monotonic()
        await self._notify_listeners(topic, partition, ps.state)

    def is_paused(self, topic: str, partition: int) -> bool:
        return (topic, partition) in self._paused_partitions

    async def get_backoff_ms(self, topic: str, partition: int) -> float:
        with self._lock:
            ps = self._get_or_create_state(topic, partition)
            if ps.state == FlowControlState.OPEN:
                ps.current_backoff_ms = 0.0
                return 0.0
            if ps.current_backoff_ms == 0.0:
                ps.current_backoff_ms = self._config.backoff_base_ms
            else:
                ps.current_backoff_ms = min(
                    ps.current_backoff_ms * self._config.backoff_multiplier,
                    self._config.backoff_max_ms,
                )
            return ps.current_backoff_ms

    async def wait_for_open(self, topic: str, partition: int, timeout: Optional[float] = None) -> bool:
        deadline = time.monotonic() + timeout if timeout else None
        while True:
            with self._lock:
                ps = self._get_or_create_state(topic, partition)
                if ps.state == FlowControlState.OPEN:
                    return True
            if deadline and time.monotonic() >= deadline:
                return False
            backoff = await self.get_backoff_ms(topic, partition)
            await asyncio.sleep(backoff / 1000.0)

    def get_state(self, topic: str, partition: int) -> FlowControlState:
        with self._lock:
            ps = self._get_or_create_state(topic, partition)
            return ps.state

    def get_partition_state(self, topic: str, partition: int) -> PartitionFlowState:
        with self._lock:
            return self._get_or_create_state(topic, partition)

    def get_all_states(self) -> Dict[Tuple[str, int], PartitionFlowState]:
        with self._lock:
            return dict(self._partition_states)

    def get_window_rate(self, topic: str, partition: int) -> float:
        with self._lock:
            ps = self._get_or_create_state(topic, partition)
            elapsed = time.monotonic() - ps.window_start_time
            if elapsed <= 0:
                return 0.0
            return ps.window_message_count / elapsed

    def register_producer(self, producer_id: str, initial_credits: Optional[int] = None) -> None:
        credits = initial_credits if initial_credits is not None else self._config.credit_initial
        self._producer_credits[producer_id] = credits
        self._producer_locks[producer_id] = asyncio.Event()
        self._producer_locks[producer_id].set()

    async def acquire_producer_credits(self, producer_id: str, permits: int = 1, timeout: Optional[float] = None) -> bool:
        if producer_id not in self._producer_credits:
            self.register_producer(producer_id)
        deadline = time.monotonic() + timeout if timeout else None
        while True:
            if self._producer_credits.get(producer_id, 0) >= permits:
                self._producer_credits[producer_id] -= permits
                if self._producer_credits[producer_id] <= 0:
                    self._producer_locks[producer_id].clear()
                return True
            if deadline and time.monotonic() >= deadline:
                return False
            try:
                remaining = (deadline - time.monotonic()) if deadline else 0.05
                await asyncio.wait_for(self._producer_locks[producer_id].wait(), timeout=min(0.05, remaining))
            except asyncio.TimeoutError:
                if deadline and time.monotonic() >= deadline:
                    return False

    def refill_producer_credits(self, producer_id: str, amount: Optional[int] = None) -> None:
        refill = amount if amount is not None else self._config.credit_refill_rate
        if producer_id in self._producer_credits:
            self._producer_credits[producer_id] = min(
                self._config.credit_initial,
                self._producer_credits[producer_id] + refill,
            )
            if self._producer_credits[producer_id] > 0 and producer_id in self._producer_locks:
                self._producer_locks[producer_id].set()

    async def _credit_refill_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self._config.credit_refill_interval)
            with self._lock:
                for key, ps in self._partition_states.items():
                    if not ps.is_paused:
                        ps.credits_remaining = min(
                            self._config.credit_initial,
                            ps.credits_remaining + self._config.credit_refill_rate,
                        )
                        old_state = ps.state
                        ps.state = self._compute_state(ps)
            for pid in list(self._producer_credits.keys()):
                self.refill_producer_credits(pid)

    async def _window_slide_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self._config.window_slide_interval)
            now = time.monotonic()
            with self._lock:
                for ps in self._partition_states.values():
                    if now - ps.window_start_time >= self._config.window_slide_interval:
                        ps.window_message_count = 0
                        ps.window_start_time = now

    def reset(self) -> None:
        with self._lock:
            self._partition_states.clear()
            self._paused_partitions.clear()
            self._producer_credits.clear()
            self._producer_locks.clear()
