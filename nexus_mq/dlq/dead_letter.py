import asyncio
import time
import threading
import uuid
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any, Callable, Awaitable
from collections import defaultdict


@dataclass
class DLQConfig:
    max_retries: int = 3
    dlq_suffix: str = ".dlq"
    per_topic_max_retries: Optional[Dict[str, int]] = None
    max_dlq_size: int = 1000000
    retention_seconds: float = 604800.0
    enable_redrive: bool = True

    def get_max_retries(self, topic: str) -> int:
        if self.per_topic_max_retries and topic in self.per_topic_max_retries:
            return self.per_topic_max_retries[topic]
        return self.max_retries


@dataclass
class DLQMessage:
    message_id: str
    original_topic: str
    original_partition: int
    original_offset: int
    key: Optional[bytes]
    value: bytes
    headers: Dict[str, str]
    error_reason: str
    retry_count: int
    timestamp: float
    dlq_topic: str
    dlq_timestamp: float = field(default_factory=time.time)
    dlq_id: str = field(default_factory=lambda: str(uuid.uuid4()))


class DeadLetterQueue:
    def __init__(self, config: Optional[DLQConfig] = None, publish_fn: Optional[Callable[[str, bytes, Optional[bytes], Dict[str, str]], Awaitable[None]]] = None):
        self._config = config or DLQConfig()
        self._publish_fn = publish_fn
        self._messages: Dict[str, List[DLQMessage]] = defaultdict(list)
        self._lock = threading.Lock()
        self._retry_counts: Dict[str, int] = {}
        self._on_dlq_listeners: list[Callable[[DLQMessage], Awaitable[None]]] = []
        self._total_dlq_count: int = 0
        self._per_topic_count: Dict[str, int] = defaultdict(int)
        self._running = False
        self._cleanup_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        self._running = True
        self._cleanup_task = asyncio.ensure_future(self._cleanup_loop())

    async def stop(self) -> None:
        self._running = False
        if self._cleanup_task:
            self._cleanup_task.cancel()
            try:
                await self._cleanup_task
            except asyncio.CancelledError:
                pass

    def add_listener(self, listener: Callable[[DLQMessage], Awaitable[None]]) -> None:
        self._on_dlq_listeners.append(listener)

    def _dlq_topic_name(self, original_topic: str) -> str:
        return f"{original_topic}{self._config.dlq_suffix}"

    def should_move_to_dlq(self, message_id: str, topic: str) -> bool:
        count = self._retry_counts.get(message_id, 0)
        max_retries = self._config.get_max_retries(topic)
        return count >= max_retries

    def record_retry(self, message_id: str) -> int:
        with self._lock:
            self._retry_counts[message_id] = self._retry_counts.get(message_id, 0) + 1
            return self._retry_counts[message_id]

    def get_retry_count(self, message_id: str) -> int:
        return self._retry_counts.get(message_id, 0)

    async def move_to_dlq(
        self,
        message_id: str,
        original_topic: str,
        original_partition: int,
        original_offset: int,
        key: Optional[bytes],
        value: bytes,
        error_reason: str,
        original_headers: Optional[Dict[str, str]] = None,
    ) -> DLQMessage:
        dlq_topic = self._dlq_topic_name(original_topic)
        headers = dict(original_headers) if original_headers else {}
        headers["x-dlq-original-topic"] = original_topic
        headers["x-dlq-original-partition"] = str(original_partition)
        headers["x-dlq-original-offset"] = str(original_offset)
        headers["x-dlq-error-reason"] = error_reason
        headers["x-dlq-retry-count"] = str(self._retry_counts.get(message_id, 0))
        headers["x-dlq-timestamp"] = str(time.time())
        headers["x-dlq-message-id"] = message_id

        dlq_msg = DLQMessage(
            message_id=message_id,
            original_topic=original_topic,
            original_partition=original_partition,
            original_offset=original_offset,
            key=key,
            value=value,
            headers=headers,
            error_reason=error_reason,
            retry_count=self._retry_counts.get(message_id, 0),
            timestamp=time.time(),
            dlq_topic=dlq_topic,
        )

        with self._lock:
            self._messages[dlq_topic].append(dlq_msg)
            self._total_dlq_count += 1
            self._per_topic_count[original_topic] += 1
            if message_id in self._retry_counts:
                del self._retry_counts[message_id]

        if self._publish_fn:
            try:
                await self._publish_fn(dlq_topic, value, key, headers)
            except Exception:
                pass

        for listener in self._on_dlq_listeners:
            try:
                await listener(dlq_msg)
            except Exception:
                pass

        return dlq_msg

    async def handle_failed_message(
        self,
        message_id: str,
        topic: str,
        partition: int,
        offset: int,
        key: Optional[bytes],
        value: bytes,
        error_reason: str,
        headers: Optional[Dict[str, str]] = None,
    ) -> Optional[DLQMessage]:
        retry_count = self.record_retry(message_id)
        if self.should_move_to_dlq(message_id, topic):
            return await self.move_to_dlq(
                message_id=message_id,
                original_topic=topic,
                original_partition=partition,
                original_offset=offset,
                key=key,
                value=value,
                error_reason=error_reason,
                original_headers=headers,
            )
        return None

    def browse(self, topic: Optional[str] = None, limit: int = 100, offset: int = 0) -> List[DLQMessage]:
        with self._lock:
            if topic:
                dlq_topic = self._dlq_topic_name(topic)
                messages = self._messages.get(dlq_topic, [])
            else:
                messages = []
                for msgs in self._messages.values():
                    messages.extend(msgs)
                messages.sort(key=lambda m: m.dlq_timestamp, reverse=True)
            return messages[offset:offset + limit]

    def browse_dlq_topic(self, dlq_topic: str, limit: int = 100, offset: int = 0) -> List[DLQMessage]:
        with self._lock:
            messages = self._messages.get(dlq_topic, [])
            return messages[offset:offset + limit]

    async def redrive(self, dlq_topic: str, message_ids: Optional[List[str]] = None) -> int:
        if not self._config.enable_redrive:
            raise RuntimeError("Redrive is disabled")
        if not self._publish_fn:
            raise RuntimeError("No publish function configured for redrive")

        with self._lock:
            messages = list(self._messages.get(dlq_topic, []))

        redriven = 0
        to_remove = []

        for msg in messages:
            if message_ids and msg.dlq_id not in message_ids:
                continue
            try:
                redrive_headers = dict(msg.headers)
                redrive_headers["x-dlq-redriven"] = "true"
                redrive_headers["x-dlq-redrive-timestamp"] = str(time.time())
                await self._publish_fn(msg.original_topic, msg.value, msg.key, redrive_headers)
                to_remove.append(msg.dlq_id)
                redriven += 1
            except Exception:
                pass

        with self._lock:
            if dlq_topic in self._messages:
                self._messages[dlq_topic] = [
                    m for m in self._messages[dlq_topic] if m.dlq_id not in to_remove
                ]

        return redriven

    async def redrive_all(self) -> Dict[str, int]:
        results = {}
        dlq_topics = list(self._messages.keys())
        for dlq_topic in dlq_topics:
            count = await self.redrive(dlq_topic)
            if count > 0:
                results[dlq_topic] = count
        return results

    def count(self, topic: Optional[str] = None) -> int:
        with self._lock:
            if topic:
                dlq_topic = self._dlq_topic_name(topic)
                return len(self._messages.get(dlq_topic, []))
            return sum(len(msgs) for msgs in self._messages.values())

    def count_per_topic(self) -> Dict[str, int]:
        with self._lock:
            return {topic: len(msgs) for topic, msgs in self._messages.items() if msgs}

    def purge(self, topic: Optional[str] = None) -> int:
        with self._lock:
            if topic:
                dlq_topic = self._dlq_topic_name(topic)
                count = len(self._messages.get(dlq_topic, []))
                self._messages[dlq_topic] = []
                return count
            total = sum(len(msgs) for msgs in self._messages.values())
            self._messages.clear()
            return total

    def get_message(self, dlq_topic: str, dlq_id: str) -> Optional[DLQMessage]:
        with self._lock:
            for msg in self._messages.get(dlq_topic, []):
                if msg.dlq_id == dlq_id:
                    return msg
            return None

    def get_dlq_topics(self) -> List[str]:
        with self._lock:
            return [t for t, msgs in self._messages.items() if msgs]

    @property
    def total_count(self) -> int:
        return self._total_dlq_count

    @property
    def per_topic_counts(self) -> Dict[str, int]:
        return dict(self._per_topic_count)

    async def _cleanup_loop(self) -> None:
        while self._running:
            await asyncio.sleep(60.0)
            cutoff = time.time() - self._config.retention_seconds
            with self._lock:
                for dlq_topic in list(self._messages.keys()):
                    self._messages[dlq_topic] = [
                        m for m in self._messages[dlq_topic]
                        if m.dlq_timestamp >= cutoff
                    ]
                    if not self._messages[dlq_topic]:
                        del self._messages[dlq_topic]

                for dlq_topic in list(self._messages.keys()):
                    if len(self._messages[dlq_topic]) > self._config.max_dlq_size:
                        self._messages[dlq_topic] = self._messages[dlq_topic][-self._config.max_dlq_size:]

    def set_publish_fn(self, fn: Callable[[str, bytes, Optional[bytes], Dict[str, str]], Awaitable[None]]) -> None:
        self._publish_fn = fn
