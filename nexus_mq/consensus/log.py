from __future__ import annotations

import json
import os
import struct
import threading
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Any, Optional, List, Dict


HEADER_FORMAT = "!IIQ"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)


@dataclass
class LogEntry:
    index: int
    term: int
    command: str
    data: Dict[str, Any] = field(default_factory=dict)

    def serialize(self) -> bytes:
        payload = json.dumps(asdict(self), separators=(",", ":")).encode("utf-8")
        header = struct.pack(HEADER_FORMAT, len(payload), self.term, self.index)
        return header + payload

    @classmethod
    def deserialize(cls, raw: bytes) -> "LogEntry":
        payload = raw[HEADER_SIZE:]
        obj = json.loads(payload.decode("utf-8"))
        return cls(
            index=obj["index"],
            term=obj["term"],
            command=obj["command"],
            data=obj.get("data", {}),
        )

    @classmethod
    def read_from_file(cls, fp) -> Optional["LogEntry"]:
        header_bytes = fp.read(HEADER_SIZE)
        if not header_bytes or len(header_bytes) < HEADER_SIZE:
            return None
        payload_len, _, _ = struct.unpack(HEADER_FORMAT, header_bytes)
        payload = fp.read(payload_len)
        if len(payload) < payload_len:
            return None
        return cls.deserialize(header_bytes + payload)


class RaftLog:
    def __init__(self, storage_path: Optional[str] = None):
        self._entries: List[LogEntry] = []
        self._lock = threading.RLock()
        self._storage_path = storage_path
        self._snapshot_last_index: int = 0
        self._snapshot_last_term: int = 0
        if self._storage_path:
            Path(self._storage_path).parent.mkdir(parents=True, exist_ok=True)
            self._load_from_disk()

    def _load_from_disk(self) -> None:
        if not self._storage_path or not os.path.exists(self._storage_path):
            return
        try:
            with open(self._storage_path, "rb") as f:
                while True:
                    entry = LogEntry.read_from_file(f)
                    if entry is None:
                        break
                    self._entries.append(entry)
        except (IOError, json.JSONDecodeError):
            pass

    def _flush_to_disk(self) -> None:
        if not self._storage_path:
            return
        try:
            with open(self._storage_path, "wb") as f:
                for entry in self._entries:
                    f.write(entry.serialize())
                f.flush()
                os.fsync(f.fileno())
        except IOError:
            pass

    def _append_entry_to_disk(self, entry: LogEntry) -> None:
        if not self._storage_path:
            return
        try:
            with open(self._storage_path, "ab") as f:
                f.write(entry.serialize())
                f.flush()
                os.fsync(f.fileno())
        except IOError:
            pass

    @property
    def last_index(self) -> int:
        with self._lock:
            if self._entries:
                return self._entries[-1].index
            return self._snapshot_last_index

    @property
    def last_term(self) -> int:
        with self._lock:
            if self._entries:
                return self._entries[-1].term
            return self._snapshot_last_term

    @property
    def length(self) -> int:
        with self._lock:
            return len(self._entries)

    def append(self, entry: LogEntry) -> LogEntry:
        with self._lock:
            if entry.index == 0:
                entry.index = self.last_index + 1
            self._entries.append(entry)
            self._append_entry_to_disk(entry)
            return entry

    def append_entries(self, entries: List[LogEntry]) -> None:
        with self._lock:
            for entry in entries:
                if entry.index == 0:
                    entry.index = self.last_index + 1
                self._entries.append(entry)
            self._flush_to_disk()

    def get(self, index: int) -> Optional[LogEntry]:
        with self._lock:
            return self._find_by_index(index)

    def _find_by_index(self, index: int) -> Optional[LogEntry]:
        offset = index - self._snapshot_last_index - 1
        if 0 <= offset < len(self._entries):
            entry = self._entries[offset]
            if entry.index == index:
                return entry
        for entry in self._entries:
            if entry.index == index:
                return entry
        return None

    def get_range(self, start_index: int, end_index: Optional[int] = None) -> List[LogEntry]:
        with self._lock:
            result = []
            for entry in self._entries:
                if entry.index >= start_index:
                    if end_index is not None and entry.index > end_index:
                        break
                    result.append(entry)
            return result

    def truncate(self, from_index: int) -> int:
        with self._lock:
            original_len = len(self._entries)
            self._entries = [e for e in self._entries if e.index < from_index]
            removed = original_len - len(self._entries)
            if removed > 0:
                self._flush_to_disk()
            return removed

    def matches(self, prev_log_index: int, prev_log_term: int) -> bool:
        with self._lock:
            if prev_log_index == 0:
                return True
            if prev_log_index == self._snapshot_last_index:
                return prev_log_term == self._snapshot_last_term
            entry = self._find_by_index(prev_log_index)
            if entry is None:
                return False
            return entry.term == prev_log_term

    def term_at(self, index: int) -> int:
        with self._lock:
            if index == 0:
                return 0
            if index == self._snapshot_last_index:
                return self._snapshot_last_term
            entry = self._find_by_index(index)
            return entry.term if entry else -1

    def compact(self, through_index: int, through_term: int) -> int:
        with self._lock:
            original_len = len(self._entries)
            self._entries = [e for e in self._entries if e.index > through_index]
            self._snapshot_last_index = through_index
            self._snapshot_last_term = through_term
            removed = original_len - len(self._entries)
            if removed > 0:
                self._flush_to_disk()
            return removed

    def entries_after(self, index: int) -> List[LogEntry]:
        return self.get_range(index + 1)

    def has_entry(self, index: int, term: int) -> bool:
        with self._lock:
            entry = self._find_by_index(index)
            if entry is None:
                return False
            return entry.term == term

    def find_conflict(self, entries: List[LogEntry]) -> Optional[int]:
        with self._lock:
            for entry in entries:
                existing = self._find_by_index(entry.index)
                if existing is not None and existing.term != entry.term:
                    return entry.index
            return None

    def apply_entries(self, prev_log_index: int, prev_log_term: int, entries: List[LogEntry]) -> bool:
        with self._lock:
            if not self.matches(prev_log_index, prev_log_term):
                return False

            if not entries:
                return True

            conflict_index = self.find_conflict(entries)
            if conflict_index is not None:
                self.truncate(conflict_index)

            for entry in entries:
                existing = self._find_by_index(entry.index)
                if existing is None:
                    self._entries.append(entry)

            self._entries.sort(key=lambda e: e.index)
            self._flush_to_disk()
            return True

    def snapshot_info(self) -> Dict[str, int]:
        return {
            "snapshot_last_index": self._snapshot_last_index,
            "snapshot_last_term": self._snapshot_last_term,
        }
