import struct
from typing import Any, Callable


def write_varint(value: int) -> bytes:
    if value < 0:
        value = value + (1 << 64)
    result = bytearray()
    while value > 0x7F:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
    result.append(value & 0x7F)
    return bytes(result)


def read_varint(data: bytes, offset: int = 0) -> tuple[int, int]:
    result = 0
    shift = 0
    pos = offset
    while pos < len(data):
        byte = data[pos]
        result |= (byte & 0x7F) << shift
        pos += 1
        if not (byte & 0x80):
            break
        shift += 7
        if shift >= 64:
            raise ValueError("Varint too long")
    return result, pos


def write_string(value: str) -> bytes:
    encoded = value.encode("utf-8")
    return struct.pack("!H", len(encoded)) + encoded


def read_string(data: bytes, offset: int = 0) -> tuple[str, int]:
    if offset + 2 > len(data):
        raise ValueError("Not enough data for string length")
    length = struct.unpack("!H", data[offset:offset + 2])[0]
    offset += 2
    if offset + length > len(data):
        raise ValueError("Not enough data for string content")
    value = data[offset:offset + length].decode("utf-8")
    return value, offset + length


def write_bytes(value: bytes) -> bytes:
    return struct.pack("!I", len(value)) + value


def read_bytes(data: bytes, offset: int = 0) -> tuple[bytes, int]:
    if offset + 4 > len(data):
        raise ValueError("Not enough data for bytes length")
    length = struct.unpack("!I", data[offset:offset + 4])[0]
    offset += 4
    if offset + length > len(data):
        raise ValueError("Not enough data for bytes content")
    value = data[offset:offset + length]
    return value, offset + length


def write_array(items: list[bytes]) -> bytes:
    parts = [struct.pack("!I", len(items))]
    for item in items:
        parts.append(struct.pack("!I", len(item)))
        parts.append(item)
    return b"".join(parts)


def read_array(data: bytes, offset: int = 0) -> tuple[list[bytes], int]:
    if offset + 4 > len(data):
        raise ValueError("Not enough data for array count")
    count = struct.unpack("!I", data[offset:offset + 4])[0]
    offset += 4
    items: list[bytes] = []
    for _ in range(count):
        if offset + 4 > len(data):
            raise ValueError("Not enough data for array item length")
        item_len = struct.unpack("!I", data[offset:offset + 4])[0]
        offset += 4
        if offset + item_len > len(data):
            raise ValueError("Not enough data for array item")
        items.append(data[offset:offset + item_len])
        offset += item_len
    return items, offset


class BufferWriter:
    def __init__(self, initial_capacity: int = 4096):
        self._buf = bytearray(initial_capacity)
        self._pos = 0

    def _ensure_capacity(self, needed: int) -> None:
        while self._pos + needed > len(self._buf):
            self._buf.extend(bytearray(len(self._buf)))

    def write_int8(self, value: int) -> "BufferWriter":
        self._ensure_capacity(1)
        struct.pack_into("!b", self._buf, self._pos, value)
        self._pos += 1
        return self

    def write_uint8(self, value: int) -> "BufferWriter":
        self._ensure_capacity(1)
        struct.pack_into("!B", self._buf, self._pos, value)
        self._pos += 1
        return self

    def write_int16(self, value: int) -> "BufferWriter":
        self._ensure_capacity(2)
        struct.pack_into("!h", self._buf, self._pos, value)
        self._pos += 2
        return self

    def write_uint16(self, value: int) -> "BufferWriter":
        self._ensure_capacity(2)
        struct.pack_into("!H", self._buf, self._pos, value)
        self._pos += 2
        return self

    def write_int32(self, value: int) -> "BufferWriter":
        self._ensure_capacity(4)
        struct.pack_into("!i", self._buf, self._pos, value)
        self._pos += 4
        return self

    def write_uint32(self, value: int) -> "BufferWriter":
        self._ensure_capacity(4)
        struct.pack_into("!I", self._buf, self._pos, value)
        self._pos += 4
        return self

    def write_int64(self, value: int) -> "BufferWriter":
        self._ensure_capacity(8)
        struct.pack_into("!q", self._buf, self._pos, value)
        self._pos += 8
        return self

    def write_uint64(self, value: int) -> "BufferWriter":
        self._ensure_capacity(8)
        struct.pack_into("!Q", self._buf, self._pos, value)
        self._pos += 8
        return self

    def write_string(self, value: str) -> "BufferWriter":
        encoded = value.encode("utf-8")
        self._ensure_capacity(2 + len(encoded))
        struct.pack_into("!H", self._buf, self._pos, len(encoded))
        self._pos += 2
        self._buf[self._pos:self._pos + len(encoded)] = encoded
        self._pos += len(encoded)
        return self

    def write_bytes(self, value: bytes) -> "BufferWriter":
        self._ensure_capacity(4 + len(value))
        struct.pack_into("!I", self._buf, self._pos, len(value))
        self._pos += 4
        self._buf[self._pos:self._pos + len(value)] = value
        self._pos += len(value)
        return self

    def write_raw(self, data: bytes) -> "BufferWriter":
        self._ensure_capacity(len(data))
        self._buf[self._pos:self._pos + len(data)] = data
        self._pos += len(data)
        return self

    def write_varint(self, value: int) -> "BufferWriter":
        encoded = write_varint(value)
        self.write_raw(encoded)
        return self

    def to_bytes(self) -> bytes:
        return bytes(self._buf[:self._pos])

    @property
    def position(self) -> int:
        return self._pos

    def reset(self) -> None:
        self._pos = 0


class BufferReader:
    def __init__(self, data: bytes):
        self._data = data
        self._pos = 0

    def read_int8(self) -> int:
        val = struct.unpack_from("!b", self._data, self._pos)[0]
        self._pos += 1
        return val

    def read_uint8(self) -> int:
        val = struct.unpack_from("!B", self._data, self._pos)[0]
        self._pos += 1
        return val

    def read_int16(self) -> int:
        val = struct.unpack_from("!h", self._data, self._pos)[0]
        self._pos += 2
        return val

    def read_uint16(self) -> int:
        val = struct.unpack_from("!H", self._data, self._pos)[0]
        self._pos += 2
        return val

    def read_int32(self) -> int:
        val = struct.unpack_from("!i", self._data, self._pos)[0]
        self._pos += 4
        return val

    def read_uint32(self) -> int:
        val = struct.unpack_from("!I", self._data, self._pos)[0]
        self._pos += 4
        return val

    def read_int64(self) -> int:
        val = struct.unpack_from("!q", self._data, self._pos)[0]
        self._pos += 8
        return val

    def read_uint64(self) -> int:
        val = struct.unpack_from("!Q", self._data, self._pos)[0]
        self._pos += 8
        return val

    def read_string(self) -> str:
        length = struct.unpack_from("!H", self._data, self._pos)[0]
        self._pos += 2
        value = self._data[self._pos:self._pos + length].decode("utf-8")
        self._pos += length
        return value

    def read_bytes(self) -> bytes:
        length = struct.unpack_from("!I", self._data, self._pos)[0]
        self._pos += 4
        value = self._data[self._pos:self._pos + length]
        self._pos += length
        return value

    def read_raw(self, length: int) -> bytes:
        value = self._data[self._pos:self._pos + length]
        self._pos += length
        return value

    def read_varint(self) -> int:
        value, new_pos = read_varint(self._data, self._pos)
        self._pos = new_pos
        return value

    @property
    def position(self) -> int:
        return self._pos

    @property
    def remaining(self) -> int:
        return len(self._data) - self._pos

    def has_remaining(self, n: int = 1) -> bool:
        return self.remaining >= n

    def peek(self, n: int = 1) -> bytes:
        return self._data[self._pos:self._pos + n]
