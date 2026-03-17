import struct
import zlib

import pytest

from nexus_mq.protocol.frames import (
    Frame, FrameType, FrameFlags, FrameEncoder, FrameDecoder,
    HEADER_SIZE, MAGIC_BYTES, PROTOCOL_VERSION,
)
from nexus_mq.protocol.codec import (
    MessageCodec, CompressionType, COMPRESSION_LEVELS,
)
from nexus_mq.protocol.serialization import (
    BufferWriter, BufferReader,
    write_varint, read_varint,
    write_string, read_string,
    write_bytes, read_bytes,
    write_array, read_array,
)
from nexus_mq.protocol.commands import (
    ProduceRequest, ProduceResponse,
    FetchRequest, FetchResponse,
    MetadataRequest, MetadataResponse,
    CreateTopicRequest, CreateTopicResponse,
    DeleteTopicRequest, DeleteTopicResponse,
    HeartbeatRequest, HeartbeatResponse,
)


class TestFrameSerialization:
    def test_roundtrip_basic(self):
        frame = Frame(
            command_type=FrameType.PRODUCE,
            payload=b"hello world",
            correlation_id=42,
            flags=FrameFlags.REQUIRES_ACK,
        )
        data = frame.to_bytes()
        restored = Frame.from_bytes(data)
        assert restored == frame
        assert restored.command_type == FrameType.PRODUCE
        assert restored.correlation_id == 42
        assert restored.payload == b"hello world"
        assert restored.has_flag(FrameFlags.REQUIRES_ACK)

    def test_empty_payload(self):
        frame = Frame(command_type=FrameType.HEARTBEAT, payload=b"")
        data = frame.to_bytes()
        assert len(data) == HEADER_SIZE
        restored = Frame.from_bytes(data)
        assert restored.payload == b""
        assert restored.command_type == FrameType.HEARTBEAT

    def test_large_payload(self, large_payload):
        frame = Frame(command_type=FrameType.PRODUCE, payload=large_payload)
        data = frame.to_bytes()
        restored = Frame.from_bytes(data)
        assert restored.payload == large_payload
        assert restored.total_size == HEADER_SIZE + len(large_payload)

    def test_invalid_magic_raises(self):
        data = struct.pack("!HHBBHI", 0x0000, PROTOCOL_VERSION, 0x01, 0, 0, 0)
        with pytest.raises(ValueError, match="Invalid magic bytes"):
            Frame.from_bytes(data)

    def test_too_short_raises(self):
        with pytest.raises(ValueError, match="Data too short"):
            Frame.from_bytes(b"\x00\x01")

    def test_flags_set_clear(self):
        frame = Frame(command_type=FrameType.ACK)
        frame.set_flag(FrameFlags.COMPRESSED)
        frame.set_flag(FrameFlags.BATCH)
        assert frame.has_flag(FrameFlags.COMPRESSED)
        assert frame.has_flag(FrameFlags.BATCH)
        frame.clear_flag(FrameFlags.COMPRESSED)
        assert not frame.has_flag(FrameFlags.COMPRESSED)
        assert frame.has_flag(FrameFlags.BATCH)


class TestFrameTypes:
    def test_all_command_types_valid(self):
        for ft in FrameType:
            frame = Frame(command_type=ft, payload=b"data")
            data = frame.to_bytes()
            restored = Frame.from_bytes(data)
            assert restored.command_type == ft

    def test_frame_type_values(self):
        assert FrameType.PRODUCE == 0x01
        assert FrameType.FETCH == 0x02
        assert FrameType.RAFT_VOTE == 0x0D
        assert FrameType.ERROR == 0x11


class TestFrameEncoder:
    def test_correlation_id_auto_increment(self):
        encoder = FrameEncoder()
        id1 = encoder.next_correlation_id()
        id2 = encoder.next_correlation_id()
        assert id1 == 1
        assert id2 == 2

    def test_correlation_id_wraps(self):
        encoder = FrameEncoder()
        encoder._correlation_counter = 0xFFFFFFFF
        next_id = encoder.next_correlation_id()
        assert next_id == 1

    def test_encode_request_returns_tuple(self):
        encoder = FrameEncoder()
        data, corr_id = encoder.encode_request(FrameType.FETCH, b"payload")
        frame = Frame.from_bytes(data)
        assert frame.correlation_id == corr_id
        assert frame.command_type == FrameType.FETCH

    def test_encode_response(self):
        encoder = FrameEncoder()
        data = encoder.encode_response(FrameType.ACK, 99, b"ok")
        frame = Frame.from_bytes(data)
        assert frame.correlation_id == 99
        assert frame.payload == b"ok"

    def test_encode_error(self):
        encoder = FrameEncoder()
        data = encoder.encode_error(55, 500, "internal error")
        frame = Frame.from_bytes(data)
        assert frame.command_type == FrameType.ERROR
        assert frame.correlation_id == 55
        error_code, error_msg = FrameDecoder.parse_error_payload(frame.payload)
        assert error_code == 500
        assert error_msg == "internal error"


class TestFrameDecoder:
    def test_streaming_partial_data(self):
        frame = Frame(command_type=FrameType.PRODUCE, payload=b"streaming test")
        full_data = frame.to_bytes()
        decoder = FrameDecoder()
        decoder.feed(full_data[:5])
        assert decoder.decode_one() is None
        decoder.feed(full_data[5:])
        result = decoder.decode_one()
        assert result is not None
        assert result == frame

    def test_decode_multiple_frames(self):
        encoder = FrameEncoder()
        frames_data = b""
        for i in range(5):
            frames_data += encoder.encode(
                FrameType.HEARTBEAT, b"", correlation_id=i
            )
        decoder = FrameDecoder()
        decoder.feed(frames_data)
        decoded = decoder.decode_all()
        assert len(decoded) == 5
        for i, f in enumerate(decoded):
            assert f.correlation_id == i

    def test_reset_clears_buffer(self):
        decoder = FrameDecoder()
        decoder.feed(b"some junk data")
        assert decoder.buffered_size > 0
        decoder.reset()
        assert decoder.buffered_size == 0


class TestMessageCodec:
    def test_encode_decode_no_compression(self, sample_message):
        codec = MessageCodec(CompressionType.NONE)
        data = codec.serialize(sample_message)
        restored = codec.deserialize(data)
        assert restored == sample_message

    def test_encode_decode_zlib_fast(self, sample_message):
        codec = MessageCodec(CompressionType.ZLIB_FAST)
        data = codec.serialize(sample_message)
        restored = codec.deserialize(data)
        assert restored == sample_message

    def test_encode_decode_zlib_default(self, sample_message):
        codec = MessageCodec(CompressionType.ZLIB_DEFAULT)
        data = codec.serialize(sample_message)
        restored = codec.deserialize(data)
        assert restored == sample_message

    def test_encode_decode_zlib_best(self, sample_message):
        codec = MessageCodec(CompressionType.ZLIB_BEST)
        data = codec.serialize(sample_message)
        restored = codec.deserialize(data)
        assert restored == sample_message

    def test_crc32_validation_fails_on_corruption(self, sample_message):
        codec = MessageCodec(CompressionType.NONE)
        data = bytearray(codec.serialize(sample_message))
        data[-1] ^= 0xFF
        with pytest.raises(ValueError, match="CRC32 mismatch"):
            codec.deserialize(bytes(data))

    def test_crc32_compute_and_validate(self):
        data = b"test data for crc"
        crc = MessageCodec.compute_crc32(data)
        assert MessageCodec.validate_crc32(data, crc)
        assert not MessageCodec.validate_crc32(data, crc ^ 1)

    def test_batch_encode_decode(self, sample_messages):
        codec = MessageCodec(CompressionType.NONE)
        batch_data = codec.serialize_batch(sample_messages)
        restored = codec.deserialize_batch(batch_data)
        assert len(restored) == len(sample_messages)
        for orig, rest in zip(sample_messages, restored):
            assert orig == rest

    def test_serialize_with_key(self, sample_message):
        codec = MessageCodec(CompressionType.NONE)
        key = b"my-key"
        data = codec.serialize_with_key(key, sample_message)
        restored_key, restored_msg = codec.deserialize_with_key(data)
        assert restored_key == key
        assert restored_msg == sample_message

    def test_compression_property(self):
        codec = MessageCodec(CompressionType.NONE)
        assert codec.compression == CompressionType.NONE
        codec.compression = CompressionType.ZLIB_BEST
        assert codec.compression == CompressionType.ZLIB_BEST


class TestBufferWriterReader:
    def test_int_roundtrip(self):
        writer = BufferWriter()
        writer.write_int8(-42)
        writer.write_uint8(200)
        writer.write_int16(-1000)
        writer.write_uint16(60000)
        writer.write_int32(-100000)
        writer.write_uint32(3000000000)
        writer.write_int64(-9999999999)
        writer.write_uint64(18000000000000000000)

        reader = BufferReader(writer.to_bytes())
        assert reader.read_int8() == -42
        assert reader.read_uint8() == 200
        assert reader.read_int16() == -1000
        assert reader.read_uint16() == 60000
        assert reader.read_int32() == -100000
        assert reader.read_uint32() == 3000000000
        assert reader.read_int64() == -9999999999
        assert reader.read_uint64() == 18000000000000000000

    def test_string_roundtrip(self):
        writer = BufferWriter()
        writer.write_string("hello world")
        writer.write_string("")
        writer.write_string("unicode: \u00e9\u00e8\u00ea")

        reader = BufferReader(writer.to_bytes())
        assert reader.read_string() == "hello world"
        assert reader.read_string() == ""
        assert reader.read_string() == "unicode: \u00e9\u00e8\u00ea"

    def test_bytes_roundtrip(self):
        writer = BufferWriter()
        writer.write_bytes(b"\x00\x01\x02\xff")
        writer.write_bytes(b"")

        reader = BufferReader(writer.to_bytes())
        assert reader.read_bytes() == b"\x00\x01\x02\xff"
        assert reader.read_bytes() == b""

    def test_varint_roundtrip(self):
        writer = BufferWriter()
        writer.write_varint(0)
        writer.write_varint(127)
        writer.write_varint(128)
        writer.write_varint(16384)

        reader = BufferReader(writer.to_bytes())
        assert reader.read_varint() == 0
        assert reader.read_varint() == 127
        assert reader.read_varint() == 128
        assert reader.read_varint() == 16384

    def test_position_and_remaining(self):
        writer = BufferWriter()
        writer.write_uint32(42)
        writer.write_uint32(99)
        data = writer.to_bytes()
        assert len(data) == 8

        reader = BufferReader(data)
        assert reader.position == 0
        assert reader.remaining == 8
        assert reader.has_remaining(8)
        reader.read_uint32()
        assert reader.position == 4
        assert reader.remaining == 4

    def test_writer_reset(self):
        writer = BufferWriter()
        writer.write_uint32(42)
        assert writer.position == 4
        writer.reset()
        assert writer.position == 0


class TestVarint:
    def test_small_value(self):
        encoded = write_varint(1)
        value, end = read_varint(encoded)
        assert value == 1

    def test_larger_value(self):
        encoded = write_varint(300)
        value, end = read_varint(encoded)
        assert value == 300

    def test_zero(self):
        encoded = write_varint(0)
        value, end = read_varint(encoded)
        assert value == 0


class TestStringArraySerialization:
    def test_string_roundtrip(self):
        encoded = write_string("hello")
        val, end = read_string(encoded)
        assert val == "hello"

    def test_bytes_roundtrip(self):
        encoded = write_bytes(b"\xde\xad\xbe\xef")
        val, end = read_bytes(encoded)
        assert val == b"\xde\xad\xbe\xef"

    def test_array_roundtrip(self):
        items = [b"alpha", b"beta", b"gamma"]
        encoded = write_array(items)
        restored, end = read_array(encoded)
        assert restored == items


class TestCommands:
    def test_produce_request_roundtrip(self):
        req = ProduceRequest(
            topic="test", partition=0,
            messages=[{"key": "k", "value": "v"}],
        )
        d = req.to_dict()
        restored = ProduceRequest.from_dict(d)
        assert restored.topic == "test"
        assert restored.partition == 0
        assert restored.messages == [{"key": "k", "value": "v"}]
        assert restored.required_acks == 1

    def test_produce_response_roundtrip(self):
        resp = ProduceResponse(topic="test", partition=0, offset=42)
        d = resp.to_dict()
        restored = ProduceResponse.from_dict(d)
        assert restored.offset == 42
        assert restored.error_code == 0

    def test_fetch_request_roundtrip(self):
        req = FetchRequest(topic="t", partition=1, offset=100, max_bytes=4096)
        d = req.to_dict()
        restored = FetchRequest.from_dict(d)
        assert restored.topic == "t"
        assert restored.offset == 100
        assert restored.max_bytes == 4096

    def test_create_topic_request_with_replica_assignments(self):
        req = CreateTopicRequest(
            topic="new-topic",
            num_partitions=3,
            replica_assignments={0: [1, 2], 1: [2, 3]},
        )
        d = req.to_dict()
        assert "0" in d["replica_assignments"]
        restored = CreateTopicRequest.from_dict(d)
        assert restored.replica_assignments == {0: [1, 2], 1: [2, 3]}

    def test_metadata_request_defaults(self):
        req = MetadataRequest()
        d = req.to_dict()
        restored = MetadataRequest.from_dict(d)
        assert restored.topics == []
        assert restored.allow_auto_topic_creation is True

    def test_heartbeat_roundtrip(self):
        req = HeartbeatRequest(group_id="g1", generation_id=5, member_id="m1")
        d = req.to_dict()
        restored = HeartbeatRequest.from_dict(d)
        assert restored.group_id == "g1"
        assert restored.generation_id == 5

    def test_delete_topic_roundtrip(self):
        req = DeleteTopicRequest(topic="dead-topic")
        d = req.to_dict()
        restored = DeleteTopicRequest.from_dict(d)
        assert restored.topic == "dead-topic"
        assert restored.timeout_ms == 30000
