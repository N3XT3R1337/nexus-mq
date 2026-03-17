import os
import struct
import time
import zlib
import threading
from dataclasses import dataclass
from typing import Optional, Iterator

RECORD_HEADER_FORMAT = "!QqIII"
RECORD_HEADER_SIZE = struct.calcsize(RECORD_HEADER_FORMAT)
SEGMENT_MAGIC = b"\x4E\x58\x53\x47"
SEGMENT_HEADER_SIZE = 16


@dataclass(frozen=True)
class Record:
    offset: int
    timestamp: int
    key: Optional[bytes]
    value: Optional[bytes]
    crc: int

    @property
    def is_tombstone(self) -> bool:
        return self.value is None

    @property
    def size(self) -> int:
        key_len = len(self.key) if self.key else 0
        value_len = len(self.value) if self.value else 0
        return RECORD_HEADER_SIZE + key_len + value_len


class Segment:
    def __init__(
        self,
        base_path: str,
        base_offset: int,
        max_size: int = 1073741824,
        index_interval: int = 4096,
    ):
        self._base_path = base_path
        self._base_offset = base_offset
        self._max_size = max_size
        self._index_interval = index_interval
        self._lock = threading.Lock()

        self._log_path = os.path.join(base_path, f"{base_offset:020d}.log")
        self._index_path = os.path.join(base_path, f"{base_offset:020d}.index")

        self._next_offset = base_offset
        self._file_size = 0
        self._sparse_index: dict[int, int] = {}
        self._bytes_since_last_index = 0
        self._closed = False

        os.makedirs(base_path, exist_ok=True)
        self._init_segment()

    def _init_segment(self) -> None:
        if os.path.exists(self._log_path):
            self._file_size = os.path.getsize(self._log_path)
            self._recover()
        else:
            with open(self._log_path, "wb") as f:
                f.write(SEGMENT_MAGIC)
                f.write(struct.pack("!I", self._base_offset))
                f.write(struct.pack("!Q", 0))
            self._file_size = SEGMENT_HEADER_SIZE

    def _recover(self) -> None:
        self._sparse_index.clear()
        with open(self._log_path, "rb") as f:
            magic = f.read(4)
            if magic != SEGMENT_MAGIC:
                raise ValueError(f"Invalid segment magic in {self._log_path}")
            f.read(4)
            f.read(8)
            pos = SEGMENT_HEADER_SIZE
            last_valid_pos = pos
            bytes_since_index = 0

            while True:
                header_data = f.read(RECORD_HEADER_SIZE)
                if len(header_data) < RECORD_HEADER_SIZE:
                    break

                offset, timestamp, key_len, value_len, stored_crc = struct.unpack(
                    RECORD_HEADER_FORMAT, header_data
                )

                key_data = f.read(key_len) if key_len > 0 else b""
                if len(key_data) != key_len:
                    break

                value_data = f.read(value_len) if value_len > 0 else b""
                if len(value_data) != value_len:
                    break

                check_data = struct.pack("!Qq", offset, timestamp) + key_data + value_data
                computed_crc = zlib.crc32(check_data) & 0xFFFFFFFF
                if computed_crc != stored_crc:
                    break

                if bytes_since_index >= self._index_interval:
                    self._sparse_index[offset] = pos
                    bytes_since_index = 0

                record_size = RECORD_HEADER_SIZE + key_len + value_len
                pos += record_size
                bytes_since_index += record_size
                last_valid_pos = pos
                self._next_offset = offset + 1

            if last_valid_pos < self._file_size:
                f.close()
                with open(self._log_path, "r+b") as wf:
                    wf.truncate(last_valid_pos)
                self._file_size = last_valid_pos
            else:
                self._file_size = last_valid_pos

        self._bytes_since_last_index = 0

    def append(
        self,
        key: Optional[bytes],
        value: Optional[bytes],
        timestamp: Optional[int] = None,
    ) -> int:
        with self._lock:
            if self._closed:
                raise RuntimeError("Segment is closed")

            if timestamp is None:
                timestamp = int(time.time() * 1000)

            key_bytes = key if key is not None else b""
            value_bytes = value if value is not None else b""
            key_len = len(key_bytes)
            value_len = len(value_bytes)

            offset = self._next_offset
            check_data = struct.pack("!Qq", offset, timestamp) + key_bytes + value_bytes
            crc = zlib.crc32(check_data) & 0xFFFFFFFF

            record_data = struct.pack(
                RECORD_HEADER_FORMAT,
                offset, timestamp, key_len, value_len, crc,
            )
            record_data += key_bytes + value_bytes
            record_size = len(record_data)

            file_pos = self._file_size

            with open(self._log_path, "ab") as f:
                f.write(record_data)

            if self._bytes_since_last_index >= self._index_interval:
                self._sparse_index[offset] = file_pos
                self._bytes_since_last_index = 0

            self._file_size += record_size
            self._bytes_since_last_index += record_size
            self._next_offset = offset + 1

            return offset

    def read(self, offset: int) -> Optional[Record]:
        with self._lock:
            file_pos = self._find_position(offset)
            if file_pos is None:
                return None

            with open(self._log_path, "rb") as f:
                f.seek(file_pos)
                while f.tell() < self._file_size:
                    record = self._read_record(f)
                    if record is None:
                        return None
                    if record.offset == offset:
                        return record
                    if record.offset > offset:
                        return None
            return None

    def scan(
        self,
        start_offset: int = 0,
        end_offset: Optional[int] = None,
        max_records: int = 0,
    ) -> list[Record]:
        records: list[Record] = []
        with self._lock:
            file_pos = self._find_position(start_offset)
            if file_pos is None:
                file_pos = SEGMENT_HEADER_SIZE

            with open(self._log_path, "rb") as f:
                f.seek(file_pos)
                while f.tell() < self._file_size:
                    record = self._read_record(f)
                    if record is None:
                        break
                    if record.offset < start_offset:
                        continue
                    if end_offset is not None and record.offset >= end_offset:
                        break
                    records.append(record)
                    if max_records > 0 and len(records) >= max_records:
                        break
        return records

    def _find_position(self, offset: int) -> Optional[int]:
        if offset < self._base_offset:
            return None
        if offset >= self._next_offset:
            return None

        best_pos = SEGMENT_HEADER_SIZE
        for idx_offset, idx_pos in self._sparse_index.items():
            if idx_offset <= offset and idx_pos > best_pos:
                best_pos = idx_pos
        return best_pos

    def _read_record(self, f) -> Optional[Record]:
        header_data = f.read(RECORD_HEADER_SIZE)
        if len(header_data) < RECORD_HEADER_SIZE:
            return None

        offset, timestamp, key_len, value_len, stored_crc = struct.unpack(
            RECORD_HEADER_FORMAT, header_data
        )

        key_data = f.read(key_len) if key_len > 0 else b""
        if key_len > 0 and len(key_data) != key_len:
            return None

        value_data = f.read(value_len) if value_len > 0 else b""
        if value_len > 0 and len(value_data) != value_len:
            return None

        key = key_data if key_len > 0 else None
        value = value_data if value_len > 0 else None

        return Record(
            offset=offset,
            timestamp=timestamp,
            key=key,
            value=value,
            crc=stored_crc,
        )

    def iter_records(self) -> Iterator[Record]:
        with open(self._log_path, "rb") as f:
            f.seek(SEGMENT_HEADER_SIZE)
            while f.tell() < self._file_size:
                record = self._read_record(f)
                if record is None:
                    break
                yield record

    @property
    def is_full(self) -> bool:
        return self._file_size >= self._max_size

    @property
    def base_offset(self) -> int:
        return self._base_offset

    @property
    def next_offset(self) -> int:
        return self._next_offset

    @property
    def size(self) -> int:
        return self._file_size

    @property
    def log_path(self) -> str:
        return self._log_path

    @property
    def record_count(self) -> int:
        return self._next_offset - self._base_offset

    def flush(self) -> None:
        with open(self._log_path, "r+b") as f:
            f.flush()
            os.fsync(f.fileno())

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self.flush()
                self._closed = True

    def delete(self) -> None:
        self.close()
        if os.path.exists(self._log_path):
            os.remove(self._log_path)
        if os.path.exists(self._index_path):
            os.remove(self._index_path)

    def save_index(self) -> None:
        with self._lock:
            with open(self._index_path, "wb") as f:
                for offset, pos in sorted(self._sparse_index.items()):
                    f.write(struct.pack("!QQ", offset, pos))

    def load_index(self) -> bool:
        if not os.path.exists(self._index_path):
            return False
        self._sparse_index.clear()
        with open(self._index_path, "rb") as f:
            while True:
                data = f.read(16)
                if len(data) < 16:
                    break
                offset, pos = struct.unpack("!QQ", data)
                self._sparse_index[offset] = pos
        return True

    def __repr__(self) -> str:
        return (
            f"Segment(base={self._base_offset}, "
            f"next={self._next_offset}, "
            f"size={self._file_size})"
        )
