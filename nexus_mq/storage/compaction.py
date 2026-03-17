import os
import time
import threading
from enum import Enum
from dataclasses import dataclass, field
from typing import Optional, Callable

from nexus_mq.storage.segment import Segment, Record


class RetentionMode(Enum):
    DELETE = "delete"
    COMPACT = "compact"
    COMPACT_DELETE = "compact_delete"


@dataclass
class RetentionPolicy:
    mode: RetentionMode = RetentionMode.DELETE
    retention_ms: int = 604800000
    retention_bytes: int = -1
    min_compaction_lag_ms: int = 0
    max_compaction_lag_ms: int = -1
    min_cleanable_ratio: float = 0.5
    delete_retention_ms: int = 86400000
    segment_ms: int = 604800000

    def is_expired(self, timestamp_ms: int, now_ms: Optional[int] = None) -> bool:
        if self.retention_ms < 0:
            return False
        if now_ms is None:
            now_ms = int(time.time() * 1000)
        return (now_ms - timestamp_ms) > self.retention_ms

    def exceeds_size(self, total_bytes: int) -> bool:
        if self.retention_bytes < 0:
            return False
        return total_bytes > self.retention_bytes

    def should_compact(self) -> bool:
        return self.mode in (RetentionMode.COMPACT, RetentionMode.COMPACT_DELETE)


class LogCompactor:
    def __init__(
        self,
        base_path: str,
        retention_policy: Optional[RetentionPolicy] = None,
        max_segment_size: int = 1073741824,
    ):
        self._base_path = base_path
        self._policy = retention_policy or RetentionPolicy()
        self._max_segment_size = max_segment_size
        self._lock = threading.Lock()
        self._running = False
        self._compact_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

    def compact_segments(self, segments: list[Segment]) -> list[Segment]:
        with self._lock:
            if len(segments) < 2:
                return segments

            latest_values: dict[bytes, Record] = {}
            tombstones: dict[bytes, int] = {}
            now_ms = int(time.time() * 1000)

            for segment in segments:
                for record in segment.iter_records():
                    if record.key is None:
                        continue
                    if record.is_tombstone:
                        tombstones[record.key] = record.timestamp
                        latest_values.pop(record.key, None)
                    else:
                        latest_values[record.key] = record
                        tombstones.pop(record.key, None)

            expired_tombstones: set[bytes] = set()
            for key, ts in tombstones.items():
                if (now_ms - ts) > self._policy.delete_retention_ms:
                    expired_tombstones.add(key)

            active_tombstones = {
                k: v for k, v in tombstones.items()
                if k not in expired_tombstones
            }

            compacted_path = os.path.join(self._base_path, ".compacting")
            os.makedirs(compacted_path, exist_ok=True)

            base_offset = segments[0].base_offset
            new_segment = Segment(
                base_path=compacted_path,
                base_offset=base_offset,
                max_size=self._max_segment_size,
            )

            new_segments: list[Segment] = [new_segment]

            sorted_records = sorted(latest_values.values(), key=lambda r: r.offset)
            for record in sorted_records:
                if new_segment.is_full:
                    new_segment.save_index()
                    new_base = new_segment.next_offset
                    new_segment = Segment(
                        base_path=compacted_path,
                        base_offset=new_base,
                        max_size=self._max_segment_size,
                    )
                    new_segments.append(new_segment)
                new_segment.append(record.key, record.value, record.timestamp)

            for key, ts in active_tombstones.items():
                if new_segment.is_full:
                    new_segment.save_index()
                    new_base = new_segment.next_offset
                    new_segment = Segment(
                        base_path=compacted_path,
                        base_offset=new_base,
                        max_size=self._max_segment_size,
                    )
                    new_segments.append(new_segment)
                new_segment.append(key, None, ts)

            for seg in new_segments:
                seg.save_index()

            for old_segment in segments:
                old_segment.delete()

            final_segments: list[Segment] = []
            for seg in new_segments:
                old_log = seg.log_path
                new_log = os.path.join(
                    self._base_path,
                    os.path.basename(old_log),
                )
                if os.path.exists(old_log):
                    os.replace(old_log, new_log)

                idx_path = old_log.replace(".log", ".index")
                new_idx = os.path.join(
                    self._base_path,
                    os.path.basename(idx_path),
                )
                if os.path.exists(idx_path):
                    os.replace(idx_path, new_idx)

                final_seg = Segment(
                    base_path=self._base_path,
                    base_offset=seg.base_offset,
                    max_size=self._max_segment_size,
                )
                final_segments.append(final_seg)

            self._cleanup_compacting_dir(compacted_path)
            return final_segments

    def apply_retention(
        self,
        segments: list[Segment],
        now_ms: Optional[int] = None,
    ) -> tuple[list[Segment], list[Segment]]:
        if now_ms is None:
            now_ms = int(time.time() * 1000)

        retained: list[Segment] = []
        expired: list[Segment] = []

        if self._policy.retention_ms >= 0:
            for segment in segments:
                records = segment.scan(
                    start_offset=segment.base_offset,
                    max_records=1,
                )
                if not records:
                    expired.append(segment)
                    continue

                newest = self._get_newest_timestamp(segment)
                if newest is not None and self._policy.is_expired(newest, now_ms):
                    expired.append(segment)
                else:
                    retained.append(segment)
        else:
            retained = list(segments)

        if self._policy.retention_bytes >= 0 and retained:
            total_size = sum(s.size for s in retained)
            while total_size > self._policy.retention_bytes and len(retained) > 1:
                removed = retained.pop(0)
                total_size -= removed.size
                expired.append(removed)

        return retained, expired

    def delete_expired(self, expired_segments: list[Segment]) -> int:
        count = 0
        for segment in expired_segments:
            segment.delete()
            count += 1
        return count

    def _get_newest_timestamp(self, segment: Segment) -> Optional[int]:
        newest = None
        for record in segment.iter_records():
            if newest is None or record.timestamp > newest:
                newest = record.timestamp
        return newest

    def _cleanup_compacting_dir(self, path: str) -> None:
        try:
            for f in os.listdir(path):
                fp = os.path.join(path, f)
                if os.path.isfile(fp):
                    os.remove(fp)
            os.rmdir(path)
        except OSError:
            pass

    def needs_compaction(self, segments: list[Segment]) -> bool:
        if not self._policy.should_compact():
            return False
        if len(segments) < 2:
            return False

        total_records = sum(s.record_count for s in segments)
        if total_records == 0:
            return False

        unique_keys: set[bytes] = set()
        total_keyed = 0
        for segment in segments:
            for record in segment.iter_records():
                if record.key is not None:
                    unique_keys.add(record.key)
                    total_keyed += 1

        if total_keyed == 0:
            return False

        dirty_ratio = 1.0 - (len(unique_keys) / total_keyed)
        return dirty_ratio >= self._policy.min_cleanable_ratio

    def start_background(
        self,
        get_segments: Callable[[], list[Segment]],
        on_compacted: Callable[[list[Segment]], None],
        interval_sec: float = 300.0,
    ) -> None:
        if self._running:
            return
        self._running = True
        self._stop_event.clear()
        self._compact_thread = threading.Thread(
            target=self._background_loop,
            args=(get_segments, on_compacted, interval_sec),
            daemon=True,
        )
        self._compact_thread.start()

    def stop_background(self) -> None:
        self._running = False
        self._stop_event.set()
        if self._compact_thread and self._compact_thread.is_alive():
            self._compact_thread.join(timeout=10.0)
        self._compact_thread = None

    def _background_loop(
        self,
        get_segments: Callable[[], list[Segment]],
        on_compacted: Callable[[list[Segment]], None],
        interval_sec: float,
    ) -> None:
        while not self._stop_event.is_set():
            try:
                segments = get_segments()

                retained, expired = self.apply_retention(segments)
                if expired:
                    self.delete_expired(expired)
                    on_compacted(retained)

                if self.needs_compaction(retained) and len(retained) >= 2:
                    compactable = retained[:-1]
                    active = retained[-1:]
                    new_segments = self.compact_segments(compactable)
                    on_compacted(new_segments + active)

            except Exception:
                pass

            self._stop_event.wait(timeout=interval_sec)

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def policy(self) -> RetentionPolicy:
        return self._policy

    @policy.setter
    def policy(self, value: RetentionPolicy) -> None:
        self._policy = value
