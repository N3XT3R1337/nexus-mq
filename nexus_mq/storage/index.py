import struct
import os
import bisect
import threading
from typing import Optional
from dataclasses import dataclass


@dataclass(frozen=True)
class IndexEntry:
    offset: int
    position: int


@dataclass(frozen=True)
class TimeIndexEntry:
    timestamp: int
    offset: int


class SparseIndex:
    def __init__(self, file_path: Optional[str] = None, max_entries: int = 1000000):
        self._file_path = file_path
        self._max_entries = max_entries
        self._offsets: list[int] = []
        self._positions: list[int] = []
        self._lock = threading.Lock()

        if file_path and os.path.exists(file_path):
            self._load_from_file()

    def add(self, offset: int, position: int) -> None:
        with self._lock:
            idx = bisect.bisect_left(self._offsets, offset)
            if idx < len(self._offsets) and self._offsets[idx] == offset:
                self._positions[idx] = position
                return
            self._offsets.insert(idx, offset)
            self._positions.insert(idx, position)
            if len(self._offsets) > self._max_entries:
                self._evict()

    def lookup(self, offset: int) -> Optional[int]:
        with self._lock:
            idx = bisect.bisect_left(self._offsets, offset)
            if idx < len(self._offsets) and self._offsets[idx] == offset:
                return self._positions[idx]
            return None

    def find_nearest(self, offset: int) -> Optional[IndexEntry]:
        with self._lock:
            if not self._offsets:
                return None
            idx = bisect.bisect_right(self._offsets, offset) - 1
            if idx < 0:
                return IndexEntry(self._offsets[0], self._positions[0])
            return IndexEntry(self._offsets[idx], self._positions[idx])

    def find_floor(self, offset: int) -> Optional[IndexEntry]:
        with self._lock:
            if not self._offsets:
                return None
            idx = bisect.bisect_right(self._offsets, offset) - 1
            if idx < 0:
                return None
            return IndexEntry(self._offsets[idx], self._positions[idx])

    def find_ceiling(self, offset: int) -> Optional[IndexEntry]:
        with self._lock:
            if not self._offsets:
                return None
            idx = bisect.bisect_left(self._offsets, offset)
            if idx >= len(self._offsets):
                return None
            return IndexEntry(self._offsets[idx], self._positions[idx])

    def remove(self, offset: int) -> bool:
        with self._lock:
            idx = bisect.bisect_left(self._offsets, offset)
            if idx < len(self._offsets) and self._offsets[idx] == offset:
                self._offsets.pop(idx)
                self._positions.pop(idx)
                return True
            return False

    def clear(self) -> None:
        with self._lock:
            self._offsets.clear()
            self._positions.clear()

    def entries(self) -> list[IndexEntry]:
        with self._lock:
            return [
                IndexEntry(o, p)
                for o, p in zip(self._offsets, self._positions)
            ]

    def save(self, file_path: Optional[str] = None) -> None:
        path = file_path or self._file_path
        if path is None:
            raise ValueError("No file path specified")
        with self._lock:
            with open(path, "wb") as f:
                f.write(struct.pack("!I", len(self._offsets)))
                for offset, position in zip(self._offsets, self._positions):
                    f.write(struct.pack("!QQ", offset, position))

    def _load_from_file(self) -> None:
        if self._file_path is None:
            return
        with open(self._file_path, "rb") as f:
            header = f.read(4)
            if len(header) < 4:
                return
            count = struct.unpack("!I", header)[0]
            for _ in range(count):
                entry_data = f.read(16)
                if len(entry_data) < 16:
                    break
                offset, position = struct.unpack("!QQ", entry_data)
                self._offsets.append(offset)
                self._positions.append(position)

    def rebuild_from_records(self, records, interval: int = 4096) -> None:
        with self._lock:
            self._offsets.clear()
            self._positions.clear()
            bytes_since_last = 0
            for record in records:
                if bytes_since_last >= interval:
                    self._offsets.append(record.offset)
                    self._positions.append(record.position)
                    bytes_since_last = 0
                bytes_since_last += record.size

    def _evict(self) -> None:
        target = self._max_entries * 3 // 4
        step = len(self._offsets) // target
        if step < 2:
            return
        new_offsets: list[int] = []
        new_positions: list[int] = []
        for i in range(0, len(self._offsets), step):
            new_offsets.append(self._offsets[i])
            new_positions.append(self._positions[i])
        if self._offsets[-1] not in new_offsets:
            new_offsets.append(self._offsets[-1])
            new_positions.append(self._positions[-1])
        self._offsets = new_offsets
        self._positions = new_positions

    @property
    def size(self) -> int:
        return len(self._offsets)

    @property
    def min_offset(self) -> Optional[int]:
        return self._offsets[0] if self._offsets else None

    @property
    def max_offset(self) -> Optional[int]:
        return self._offsets[-1] if self._offsets else None

    def __len__(self) -> int:
        return len(self._offsets)

    def __contains__(self, offset: int) -> bool:
        return self.lookup(offset) is not None


class TimeIndex:
    def __init__(self, file_path: Optional[str] = None, max_entries: int = 1000000):
        self._file_path = file_path
        self._max_entries = max_entries
        self._timestamps: list[int] = []
        self._offsets: list[int] = []
        self._lock = threading.Lock()

        if file_path and os.path.exists(file_path):
            self._load_from_file()

    def add(self, timestamp: int, offset: int) -> None:
        with self._lock:
            idx = bisect.bisect_left(self._timestamps, timestamp)
            if idx < len(self._timestamps) and self._timestamps[idx] == timestamp:
                self._offsets[idx] = offset
                return
            self._timestamps.insert(idx, timestamp)
            self._offsets.insert(idx, offset)
            if len(self._timestamps) > self._max_entries:
                self._evict()

    def lookup(self, timestamp: int) -> Optional[int]:
        with self._lock:
            idx = bisect.bisect_right(self._timestamps, timestamp) - 1
            if idx < 0:
                return None
            return self._offsets[idx]

    def find_offset_for_time(self, timestamp: int) -> Optional[int]:
        with self._lock:
            idx = bisect.bisect_left(self._timestamps, timestamp)
            if idx >= len(self._timestamps):
                return None
            return self._offsets[idx]

    def find_time_for_offset(self, offset: int) -> Optional[int]:
        with self._lock:
            idx = bisect.bisect_left(self._offsets, offset)
            if idx < len(self._offsets) and self._offsets[idx] == offset:
                return self._timestamps[idx]
            return None

    def entries_in_range(
        self, start_ts: int, end_ts: int
    ) -> list[TimeIndexEntry]:
        with self._lock:
            start_idx = bisect.bisect_left(self._timestamps, start_ts)
            end_idx = bisect.bisect_right(self._timestamps, end_ts)
            return [
                TimeIndexEntry(self._timestamps[i], self._offsets[i])
                for i in range(start_idx, end_idx)
            ]

    def clear(self) -> None:
        with self._lock:
            self._timestamps.clear()
            self._offsets.clear()

    def save(self, file_path: Optional[str] = None) -> None:
        path = file_path or self._file_path
        if path is None:
            raise ValueError("No file path specified")
        with self._lock:
            with open(path, "wb") as f:
                f.write(struct.pack("!I", len(self._timestamps)))
                for ts, offset in zip(self._timestamps, self._offsets):
                    f.write(struct.pack("!qQ", ts, offset))

    def _load_from_file(self) -> None:
        if self._file_path is None:
            return
        with open(self._file_path, "rb") as f:
            header = f.read(4)
            if len(header) < 4:
                return
            count = struct.unpack("!I", header)[0]
            for _ in range(count):
                entry_data = f.read(16)
                if len(entry_data) < 16:
                    break
                ts, offset = struct.unpack("!qQ", entry_data)
                self._timestamps.append(ts)
                self._offsets.append(offset)

    def _evict(self) -> None:
        target = self._max_entries * 3 // 4
        step = len(self._timestamps) // target
        if step < 2:
            return
        new_ts: list[int] = []
        new_offsets: list[int] = []
        for i in range(0, len(self._timestamps), step):
            new_ts.append(self._timestamps[i])
            new_offsets.append(self._offsets[i])
        if self._timestamps[-1] not in new_ts:
            new_ts.append(self._timestamps[-1])
            new_offsets.append(self._offsets[-1])
        self._timestamps = new_ts
        self._offsets = new_offsets

    @property
    def size(self) -> int:
        return len(self._timestamps)

    @property
    def min_timestamp(self) -> Optional[int]:
        return self._timestamps[0] if self._timestamps else None

    @property
    def max_timestamp(self) -> Optional[int]:
        return self._timestamps[-1] if self._timestamps else None

    def __len__(self) -> int:
        return len(self._timestamps)
