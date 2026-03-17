import struct
import zlib
import json
from enum import IntEnum
from typing import Any


class CompressionType(IntEnum):
    NONE = 0
    ZLIB_FAST = 1
    ZLIB_DEFAULT = 2
    ZLIB_BEST = 3


COMPRESSION_LEVELS = {
    CompressionType.NONE: 0,
    CompressionType.ZLIB_FAST: 1,
    CompressionType.ZLIB_DEFAULT: 6,
    CompressionType.ZLIB_BEST: 9,
}

MESSAGE_HEADER_FORMAT = "!BBIQ"
MESSAGE_HEADER_SIZE = struct.calcsize(MESSAGE_HEADER_FORMAT)
CODEC_VERSION = 1


class MessageCodec:
    def __init__(self, compression: CompressionType = CompressionType.NONE):
        self._compression = compression

    @property
    def compression(self) -> CompressionType:
        return self._compression

    @compression.setter
    def compression(self, value: CompressionType) -> None:
        self._compression = value

    def serialize(self, message: dict[str, Any]) -> bytes:
        raw = self._encode_msgpack_like(message)
        compressed, comp_type = self._compress(raw)
        crc = zlib.crc32(compressed) & 0xFFFFFFFF
        header = struct.pack(
            MESSAGE_HEADER_FORMAT,
            CODEC_VERSION,
            comp_type,
            crc,
            len(compressed),
        )
        return header + compressed

    def deserialize(self, data: bytes) -> dict[str, Any]:
        if len(data) < MESSAGE_HEADER_SIZE:
            raise ValueError(f"Data too short: {len(data)} < {MESSAGE_HEADER_SIZE}")

        version, comp_type, expected_crc, payload_len = struct.unpack(
            MESSAGE_HEADER_FORMAT, data[:MESSAGE_HEADER_SIZE]
        )

        if version != CODEC_VERSION:
            raise ValueError(f"Unsupported codec version: {version}")

        compressed = data[MESSAGE_HEADER_SIZE:MESSAGE_HEADER_SIZE + payload_len]
        if len(compressed) != payload_len:
            raise ValueError("Incomplete message payload")

        actual_crc = zlib.crc32(compressed) & 0xFFFFFFFF
        if actual_crc != expected_crc:
            raise ValueError(
                f"CRC32 mismatch: expected 0x{expected_crc:08X}, got 0x{actual_crc:08X}"
            )

        raw = self._decompress(compressed, CompressionType(comp_type))
        return self._decode_msgpack_like(raw)

    def serialize_batch(self, messages: list[dict[str, Any]]) -> bytes:
        parts: list[bytes] = []
        for msg in messages:
            serialized = self.serialize(msg)
            parts.append(struct.pack("!I", len(serialized)))
            parts.append(serialized)
        count_header = struct.pack("!I", len(messages))
        return count_header + b"".join(parts)

    def deserialize_batch(self, data: bytes) -> list[dict[str, Any]]:
        if len(data) < 4:
            raise ValueError("Batch data too short")

        count = struct.unpack("!I", data[:4])[0]
        offset = 4
        messages: list[dict[str, Any]] = []

        for _ in range(count):
            if offset + 4 > len(data):
                raise ValueError("Incomplete batch entry length")
            msg_len = struct.unpack("!I", data[offset:offset + 4])[0]
            offset += 4

            if offset + msg_len > len(data):
                raise ValueError("Incomplete batch entry data")
            msg_data = data[offset:offset + msg_len]
            offset += msg_len

            messages.append(self.deserialize(msg_data))

        return messages

    def _compress(self, data: bytes) -> tuple[bytes, int]:
        if self._compression == CompressionType.NONE:
            return data, CompressionType.NONE

        level = COMPRESSION_LEVELS[self._compression]
        compressed = zlib.compress(data, level)

        if len(compressed) >= len(data):
            return data, CompressionType.NONE

        return compressed, self._compression

    def _decompress(self, data: bytes, comp_type: CompressionType) -> bytes:
        if comp_type == CompressionType.NONE:
            return data
        return zlib.decompress(data)

    @staticmethod
    def _encode_msgpack_like(obj: Any) -> bytes:
        return json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

    @staticmethod
    def _decode_msgpack_like(data: bytes) -> Any:
        return json.loads(data.decode("utf-8"))

    @staticmethod
    def compute_crc32(data: bytes) -> int:
        return zlib.crc32(data) & 0xFFFFFFFF

    @staticmethod
    def validate_crc32(data: bytes, expected: int) -> bool:
        return (zlib.crc32(data) & 0xFFFFFFFF) == expected

    def estimate_compressed_size(self, data: bytes) -> int:
        if self._compression == CompressionType.NONE:
            return len(data)
        level = COMPRESSION_LEVELS[self._compression]
        return len(zlib.compress(data, level))

    def serialize_with_key(self, key: bytes, value: dict[str, Any]) -> bytes:
        value_bytes = self.serialize(value)
        return struct.pack("!I", len(key)) + key + struct.pack("!I", len(value_bytes)) + value_bytes

    def deserialize_with_key(self, data: bytes) -> tuple[bytes, dict[str, Any]]:
        offset = 0
        key_len = struct.unpack("!I", data[offset:offset + 4])[0]
        offset += 4
        key = data[offset:offset + key_len]
        offset += key_len
        value_len = struct.unpack("!I", data[offset:offset + 4])[0]
        offset += 4
        value = self.deserialize(data[offset:offset + value_len])
        return key, value
