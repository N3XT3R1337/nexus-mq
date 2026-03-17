import zlib
import struct
from enum import IntEnum
from dataclasses import dataclass, field
from typing import Optional


class CompressionType(IntEnum):
    NONE = 0
    ZLIB = 1
    ZLIB_FAST = 2
    ZLIB_BEST = 3


COMPRESSION_LEVEL_MAP = {
    CompressionType.NONE: 0,
    CompressionType.ZLIB: 6,
    CompressionType.ZLIB_FAST: 1,
    CompressionType.ZLIB_BEST: 9,
}

AUTO_SELECT_THRESHOLD_SMALL = 256
AUTO_SELECT_THRESHOLD_LARGE = 65536


@dataclass
class CompressionStats:
    total_input_bytes: int = 0
    total_output_bytes: int = 0
    compression_count: int = 0
    decompression_count: int = 0

    @property
    def ratio(self) -> float:
        if self.total_input_bytes == 0:
            return 1.0
        return self.total_output_bytes / self.total_input_bytes

    @property
    def savings_percent(self) -> float:
        return (1.0 - self.ratio) * 100.0

    def reset(self) -> None:
        self.total_input_bytes = 0
        self.total_output_bytes = 0
        self.compression_count = 0
        self.decompression_count = 0


class Compressor:
    MAGIC = b"\x4e\x58\x43"

    def __init__(self, compression_type: CompressionType = CompressionType.ZLIB):
        self._compression_type = compression_type
        self._stats = CompressionStats()
        self._last_original_size: int = 0

    @property
    def compression_type(self) -> CompressionType:
        return self._compression_type

    @property
    def stats(self) -> CompressionStats:
        return self._stats

    def compress(self, data: bytes) -> bytes:
        self._last_original_size = len(data)

        if self._compression_type == CompressionType.NONE:
            return self._wrap(data, CompressionType.NONE)

        level = COMPRESSION_LEVEL_MAP[self._compression_type]
        compressed = zlib.compress(data, level)

        self._stats.total_input_bytes += len(data)
        self._stats.total_output_bytes += len(compressed)
        self._stats.compression_count += 1

        if len(compressed) >= len(data):
            return self._wrap(data, CompressionType.NONE)

        return self._wrap(compressed, self._compression_type)

    def decompress(self, data: bytes) -> bytes:
        if len(data) < 8:
            raise ValueError("Compressed data too short")

        if data[:3] != self.MAGIC:
            raise ValueError("Invalid compression magic bytes")

        comp_type = CompressionType(data[3])
        original_size = struct.unpack("!I", data[4:8])[0]
        payload = data[8:]

        if comp_type == CompressionType.NONE:
            result = payload
        else:
            result = zlib.decompress(payload)

        if len(result) != original_size:
            raise ValueError(
                f"Decompressed size mismatch: expected {original_size}, got {len(result)}"
            )

        self._stats.decompression_count += 1
        return result

    def compress_batch(self, records: list[bytes]) -> bytes:
        count_header = struct.pack("!I", len(records))
        parts = [count_header]
        for record in records:
            parts.append(struct.pack("!I", len(record)))
            parts.append(record)
        combined = b"".join(parts)
        return self.compress(combined)

    def decompress_batch(self, data: bytes) -> list[bytes]:
        combined = self.decompress(data)
        if len(combined) < 4:
            raise ValueError("Batch data too short")

        count = struct.unpack("!I", combined[:4])[0]
        offset = 4
        records: list[bytes] = []

        for _ in range(count):
            if offset + 4 > len(combined):
                raise ValueError("Truncated batch record")
            rec_len = struct.unpack("!I", combined[offset:offset + 4])[0]
            offset += 4
            if offset + rec_len > len(combined):
                raise ValueError("Truncated batch record data")
            records.append(combined[offset:offset + rec_len])
            offset += rec_len

        return records

    def _wrap(self, data: bytes, comp_type: CompressionType) -> bytes:
        if comp_type == CompressionType.NONE:
            original_size = len(data)
        else:
            original_size = self._last_original_size
        header = self.MAGIC + struct.pack("!BI", comp_type, original_size)
        return header + data

    @staticmethod
    def auto_select(data_size: int) -> CompressionType:
        if data_size < AUTO_SELECT_THRESHOLD_SMALL:
            return CompressionType.NONE
        if data_size > AUTO_SELECT_THRESHOLD_LARGE:
            return CompressionType.ZLIB_BEST
        return CompressionType.ZLIB_FAST

    def estimate_ratio(self, sample: bytes) -> float:
        if len(sample) == 0:
            return 1.0
        level = COMPRESSION_LEVEL_MAP.get(self._compression_type, 6)
        if level == 0:
            return 1.0
        compressed = zlib.compress(sample, level)
        return len(compressed) / len(sample)

    def reset_stats(self) -> None:
        self._stats.reset()
