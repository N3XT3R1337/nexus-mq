import os
import struct
import threading
import time
from typing import Optional

from nexus_mq.storage.segment import Segment, Record, SEGMENT_MAGIC


class CommitLog:
    def __init__(
        self,
        base_path: str,
        max_segment_size: int = 1073741824,
        index_interval: int = 4096,
        flush_interval_ms: int = 1000,
    ):
        self._base_path = base_path
        self._max_segment_size = max_segment_size
        self._index_interval = index_interval
        self._flush_interval_ms = flush_interval_ms
        self._lock = threading.Lock()

        self._segments: list[Segment] = []
        self._active_segment: Optional[Segment] = None
        self._high_watermark: int = -1
        self._log_start_offset: int = 0
        self._closed = False
        self._last_flush_time = 0

        os.makedirs(base_path, exist_ok=True)
        self._recover()

    def _recover(self) -> None:
        segment_files = self._discover_segments()

        if not segment_files:
            self._create_new_segment(0)
            return

        for base_offset in segment_files:
            try:
                segment = Segment(
                    base_path=self._base_path,
                    base_offset=base_offset,
                    max_size=self._max_segment_size,
                    index_interval=self._index_interval,
                )
                self._segments.append(segment)
            except ValueError:
                self._handle_corrupted_segment(base_offset)

        self._segments.sort(key=lambda s: s.base_offset)

        if self._segments:
            self._active_segment = self._segments[-1]
            self._log_start_offset = self._segments[0].base_offset
            self._update_high_watermark()
        else:
            self._create_new_segment(0)

    def _discover_segments(self) -> list[int]:
        offsets: list[int] = []
        if not os.path.exists(self._base_path):
            return offsets
        for filename in os.listdir(self._base_path):
            if filename.endswith(".log"):
                try:
                    base_offset = int(filename.replace(".log", ""))
                    offsets.append(base_offset)
                except ValueError:
                    pass
        return sorted(offsets)

    def _handle_corrupted_segment(self, base_offset: int) -> None:
        log_path = os.path.join(self._base_path, f"{base_offset:020d}.log")
        corrupt_path = log_path + ".corrupt"
        if os.path.exists(log_path):
            os.rename(log_path, corrupt_path)

    def _create_new_segment(self, base_offset: int) -> Segment:
        segment = Segment(
            base_path=self._base_path,
            base_offset=base_offset,
            max_size=self._max_segment_size,
            index_interval=self._index_interval,
        )
        self._segments.append(segment)
        self._active_segment = segment
        return segment

    def _update_high_watermark(self) -> None:
        if self._active_segment and self._active_segment.next_offset > 0:
            self._high_watermark = self._active_segment.next_offset - 1

    def _maybe_roll_segment(self) -> None:
        if self._active_segment and self._active_segment.is_full:
            next_offset = self._active_segment.next_offset
            self._active_segment.save_index()
            self._create_new_segment(next_offset)

    def append(
        self,
        key: Optional[bytes],
        value: Optional[bytes],
        timestamp: Optional[int] = None,
    ) -> int:
        with self._lock:
            if self._closed:
                raise RuntimeError("CommitLog is closed")

            self._maybe_roll_segment()

            if self._active_segment is None:
                raise RuntimeError("No active segment")

            offset = self._active_segment.append(key, value, timestamp)
            self._high_watermark = offset
            self._maybe_flush()
            return offset

    def append_batch(
        self,
        records: list[tuple[Optional[bytes], Optional[bytes]]],
        timestamp: Optional[int] = None,
    ) -> list[int]:
        offsets: list[int] = []
        with self._lock:
            if self._closed:
                raise RuntimeError("CommitLog is closed")

            for key, value in records:
                self._maybe_roll_segment()
                if self._active_segment is None:
                    raise RuntimeError("No active segment")
                offset = self._active_segment.append(key, value, timestamp)
                offsets.append(offset)
                self._high_watermark = offset

            self._maybe_flush()
        return offsets

    def read(self, offset: int) -> Optional[Record]:
        with self._lock:
            segment = self._find_segment(offset)
            if segment is None:
                return None
            return segment.read(offset)

    def scan(
        self,
        start_offset: int = 0,
        end_offset: Optional[int] = None,
        max_records: int = 0,
    ) -> list[Record]:
        records: list[Record] = []
        with self._lock:
            remaining = max_records if max_records > 0 else float("inf")

            for segment in self._segments:
                if end_offset is not None and segment.base_offset >= end_offset:
                    break
                if segment.next_offset <= start_offset:
                    continue

                seg_records = segment.scan(
                    start_offset=max(start_offset, segment.base_offset),
                    end_offset=end_offset,
                    max_records=int(remaining) if remaining != float("inf") else 0,
                )
                records.extend(seg_records)
                remaining -= len(seg_records)
                if remaining <= 0:
                    break
        return records

    def _find_segment(self, offset: int) -> Optional[Segment]:
        result: Optional[Segment] = None
        for segment in self._segments:
            if segment.base_offset <= offset:
                result = segment
            else:
                break
        return result

    def _maybe_flush(self) -> None:
        now = int(time.time() * 1000)
        if now - self._last_flush_time >= self._flush_interval_ms:
            if self._active_segment:
                self._active_segment.flush()
            self._last_flush_time = now

    def flush(self) -> None:
        with self._lock:
            for segment in self._segments:
                segment.flush()
            self._last_flush_time = int(time.time() * 1000)

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                for segment in self._segments:
                    segment.save_index()
                    segment.close()
                self._closed = True

    @property
    def high_watermark(self) -> int:
        return self._high_watermark

    @high_watermark.setter
    def high_watermark(self, value: int) -> None:
        with self._lock:
            if value > self._high_watermark:
                self._high_watermark = value

    @property
    def log_start_offset(self) -> int:
        return self._log_start_offset

    @property
    def log_end_offset(self) -> int:
        if self._active_segment:
            return self._active_segment.next_offset
        return 0

    @property
    def segment_count(self) -> int:
        return len(self._segments)

    @property
    def segments(self) -> list[Segment]:
        return list(self._segments)

    @property
    def total_size(self) -> int:
        return sum(s.size for s in self._segments)

    def delete_segments_before(self, offset: int) -> int:
        with self._lock:
            to_remove: list[Segment] = []
            for segment in self._segments:
                if segment.next_offset <= offset and segment != self._active_segment:
                    to_remove.append(segment)

            for segment in to_remove:
                segment.delete()
                self._segments.remove(segment)

            if self._segments:
                self._log_start_offset = self._segments[0].base_offset

            return len(to_remove)

    def truncate_to(self, offset: int) -> None:
        with self._lock:
            to_remove: list[Segment] = []
            for segment in self._segments:
                if segment.base_offset >= offset:
                    to_remove.append(segment)

            for segment in to_remove:
                segment.delete()
                self._segments.remove(segment)

            if not self._segments:
                self._create_new_segment(offset)
            else:
                self._active_segment = self._segments[-1]

            self._update_high_watermark()

    def oldest_timestamp(self) -> Optional[int]:
        if not self._segments:
            return None
        first_segment = self._segments[0]
        records = first_segment.scan(
            start_offset=first_segment.base_offset,
            max_records=1,
        )
        if records:
            return records[0].timestamp
        return None

    def newest_timestamp(self) -> Optional[int]:
        if not self._active_segment:
            return None
        records = self._active_segment.scan(
            start_offset=self._active_segment.base_offset,
        )
        if records:
            return records[-1].timestamp
        return None

    def __repr__(self) -> str:
        return (
            f"CommitLog(segments={len(self._segments)}, "
            f"hwm={self._high_watermark}, "
            f"start={self._log_start_offset}, "
            f"end={self.log_end_offset})"
        )

    def __enter__(self) -> "CommitLog":
        return self

    def __exit__(self, *args) -> None:
        self.close()
