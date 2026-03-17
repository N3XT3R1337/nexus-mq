import struct
from enum import IntEnum
from typing import Optional

MAGIC_BYTES = 0x4E58
PROTOCOL_VERSION = 1
HEADER_FORMAT = "!HHBBHI"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)


class FrameType(IntEnum):
    PRODUCE = 0x01
    FETCH = 0x02
    METADATA = 0x03
    OFFSET_COMMIT = 0x04
    OFFSET_FETCH = 0x05
    HEARTBEAT = 0x06
    JOIN_GROUP = 0x07
    LEAVE_GROUP = 0x08
    SYNC_GROUP = 0x09
    CREATE_TOPIC = 0x0A
    DELETE_TOPIC = 0x0B
    DESCRIBE_TOPIC = 0x0C
    RAFT_VOTE = 0x0D
    RAFT_APPEND = 0x0E
    RAFT_HEARTBEAT = 0x0F
    ACK = 0x10
    ERROR = 0x11


class FrameFlags(IntEnum):
    NONE = 0x00
    COMPRESSED = 0x01
    BATCH = 0x02
    REQUIRES_ACK = 0x04
    LAST_FRAME = 0x08
    ENCRYPTED = 0x10
    PRIORITY = 0x20
    IDEMPOTENT = 0x40


class Frame:
    __slots__ = (
        "magic", "version", "command_type", "flags",
        "correlation_id", "payload",
    )

    def __init__(
        self,
        command_type: FrameType,
        payload: bytes = b"",
        correlation_id: int = 0,
        flags: int = FrameFlags.NONE,
        version: int = PROTOCOL_VERSION,
    ):
        self.magic = MAGIC_BYTES
        self.version = version
        self.command_type = command_type
        self.flags = flags
        self.correlation_id = correlation_id
        self.payload = payload

    def to_bytes(self) -> bytes:
        header = struct.pack(
            HEADER_FORMAT,
            self.magic,
            self.version,
            self.command_type,
            self.flags,
            self.correlation_id,
            len(self.payload),
        )
        return header + self.payload

    @classmethod
    def from_bytes(cls, data: bytes) -> "Frame":
        if len(data) < HEADER_SIZE:
            raise ValueError(f"Data too short for frame header: {len(data)} < {HEADER_SIZE}")

        magic, version, cmd_type, flags, corr_id, payload_len = struct.unpack(
            HEADER_FORMAT, data[:HEADER_SIZE]
        )

        if magic != MAGIC_BYTES:
            raise ValueError(f"Invalid magic bytes: 0x{magic:04X}")

        if version != PROTOCOL_VERSION:
            raise ValueError(f"Unsupported protocol version: {version}")

        total_size = HEADER_SIZE + payload_len
        if len(data) < total_size:
            raise ValueError(f"Incomplete frame: need {total_size}, got {len(data)}")

        payload = data[HEADER_SIZE:total_size]

        return cls(
            command_type=FrameType(cmd_type),
            payload=payload,
            correlation_id=corr_id,
            flags=flags,
            version=version,
        )

    @property
    def total_size(self) -> int:
        return HEADER_SIZE + len(self.payload)

    def has_flag(self, flag: FrameFlags) -> bool:
        return bool(self.flags & flag)

    def set_flag(self, flag: FrameFlags) -> None:
        self.flags |= flag

    def clear_flag(self, flag: FrameFlags) -> None:
        self.flags &= ~flag

    def __repr__(self) -> str:
        return (
            f"Frame(type={self.command_type.name}, "
            f"corr_id={self.correlation_id}, "
            f"flags=0x{self.flags:02X}, "
            f"payload_len={len(self.payload)})"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Frame):
            return NotImplemented
        return (
            self.command_type == other.command_type
            and self.correlation_id == other.correlation_id
            and self.flags == other.flags
            and self.payload == other.payload
        )


class FrameEncoder:
    def __init__(self):
        self._correlation_counter: int = 0

    def next_correlation_id(self) -> int:
        self._correlation_counter += 1
        if self._correlation_counter > 0xFFFFFFFF:
            self._correlation_counter = 1
        return self._correlation_counter

    def encode(
        self,
        command_type: FrameType,
        payload: bytes = b"",
        correlation_id: Optional[int] = None,
        flags: int = FrameFlags.NONE,
    ) -> bytes:
        if correlation_id is None:
            correlation_id = self.next_correlation_id()
        frame = Frame(
            command_type=command_type,
            payload=payload,
            correlation_id=correlation_id,
            flags=flags,
        )
        return frame.to_bytes()

    def encode_request(
        self,
        command_type: FrameType,
        payload: bytes = b"",
        flags: int = FrameFlags.NONE,
    ) -> tuple[bytes, int]:
        corr_id = self.next_correlation_id()
        data = self.encode(command_type, payload, corr_id, flags)
        return data, corr_id

    def encode_response(
        self,
        command_type: FrameType,
        correlation_id: int,
        payload: bytes = b"",
        flags: int = FrameFlags.NONE,
    ) -> bytes:
        return self.encode(command_type, payload, correlation_id, flags)

    def encode_error(
        self,
        correlation_id: int,
        error_code: int,
        error_message: str,
    ) -> bytes:
        msg_bytes = error_message.encode("utf-8")
        payload = struct.pack("!HI", error_code, len(msg_bytes)) + msg_bytes
        return self.encode(FrameType.ERROR, payload, correlation_id)


class FrameDecoder:
    def __init__(self):
        self._buffer: bytearray = bytearray()

    def feed(self, data: bytes) -> None:
        self._buffer.extend(data)

    def decode_one(self) -> Optional[Frame]:
        if len(self._buffer) < HEADER_SIZE:
            return None

        magic, version, cmd_type, flags, corr_id, payload_len = struct.unpack(
            HEADER_FORMAT, bytes(self._buffer[:HEADER_SIZE])
        )

        if magic != MAGIC_BYTES:
            self._skip_to_next_magic()
            return None

        total_size = HEADER_SIZE + payload_len
        if len(self._buffer) < total_size:
            return None

        frame_data = bytes(self._buffer[:total_size])
        del self._buffer[:total_size]

        return Frame.from_bytes(frame_data)

    def decode_all(self) -> list[Frame]:
        frames: list[Frame] = []
        while True:
            frame = self.decode_one()
            if frame is None:
                break
            frames.append(frame)
        return frames

    def _skip_to_next_magic(self) -> None:
        magic_high = (MAGIC_BYTES >> 8) & 0xFF
        magic_low = MAGIC_BYTES & 0xFF
        idx = 1
        while idx < len(self._buffer) - 1:
            if self._buffer[idx] == magic_high and self._buffer[idx + 1] == magic_low:
                del self._buffer[:idx]
                return
            idx += 1
        del self._buffer[:]

    def reset(self) -> None:
        self._buffer.clear()

    @property
    def buffered_size(self) -> int:
        return len(self._buffer)

    @staticmethod
    def parse_error_payload(payload: bytes) -> tuple[int, str]:
        if len(payload) < 6:
            raise ValueError("Error payload too short")
        error_code, msg_len = struct.unpack("!HI", payload[:6])
        error_message = payload[6:6 + msg_len].decode("utf-8")
        return error_code, error_message
