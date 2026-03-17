import asyncio
import time
import pytest
from unittest.mock import patch

from nexus_mq.producer.batcher import RecordBatcher, ProducerRecord, ProducerBatch
from nexus_mq.producer.compressor import Compressor, CompressionType
from nexus_mq.producer.idempotent import SequenceState, SequencePersistence


@pytest.fixture
def batcher():
    return RecordBatcher(
        batch_size=1024,
        linger_ms=10,
        max_batch_bytes=4096,
        memory_limit=65536,
    )


@pytest.fixture
def record():
    return ProducerRecord(topic="t", key=b"k", value=b"v" * 100)


def test_record_batcher_accumulation(batcher, record):
    future = batcher.append("t", 0, record)
    assert future is not None
    assert batcher.pending_count() == 1
    assert batcher.has_pending()


def test_record_batcher_drain_all(batcher, record):
    batcher.append("t", 0, record)
    batcher.append("t", 1, ProducerRecord(topic="t", key=b"k2", value=b"v2"))
    batches = batcher.drain_all()
    assert len(batches) == 2
    assert batcher.pending_count() == 0


def test_producer_batch_size_tracking():
    batch = ProducerBatch(topic="t", partition=0)
    r1 = ProducerRecord(topic="t", key=b"aaa", value=b"bbb")
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(asyncio.sleep(0))
        asyncio.set_event_loop(loop)
        fut = batch.try_append(r1, 99999)
        assert fut is not None
        assert batch.size_bytes == r1.size_bytes
        assert batch.record_count == 1

        r2 = ProducerRecord(topic="t", key=b"cc", value=b"dd")
        batch.try_append(r2, 99999)
        assert batch.record_count == 2
        assert batch.size_bytes == r1.size_bytes + r2.size_bytes
    finally:
        loop.close()


def test_compressor_roundtrip():
    comp = Compressor(CompressionType.ZLIB)
    data = b"hello world repeated " * 50
    compressed = comp.compress(data)
    decompressed = comp.decompress(compressed)
    assert decompressed == data


def test_compression_type_selection():
    assert Compressor.auto_select(100) == CompressionType.NONE
    assert Compressor.auto_select(1000) == CompressionType.ZLIB_FAST
    assert Compressor.auto_select(100000) == CompressionType.ZLIB_BEST


def test_compression_ratio_tracking():
    comp = Compressor(CompressionType.ZLIB)
    data = b"repetitive " * 500
    comp.compress(data)
    assert comp.stats.compression_count == 1
    assert comp.stats.total_input_bytes == len(data)
    assert comp.stats.ratio < 1.0


def test_sequence_state_allocation():
    state = SequenceState()
    assert state.allocate() == 0
    assert state.allocate() == 1
    assert state.allocate() == 2
    assert state.next_sequence == 3


def test_sequence_state_acknowledge():
    state = SequenceState()
    state.allocate()
    state.allocate()
    assert state.acknowledge(0) is True
    assert state.acknowledge(1) is True
    assert state.acknowledge(0) is False
    assert state.last_acked_sequence == 1


def test_sequence_persistence_save_load(tmp_path):
    path = str(tmp_path / "seq.json")
    persistence = SequencePersistence(path)
    tp = ("topic-a", 0)
    s = persistence.get_state(tp)
    s.allocate()
    s.allocate()
    s.acknowledge(1)
    persistence.save()

    persistence2 = SequencePersistence(path)
    persistence2.load()
    s2 = persistence2.get_state(tp)
    assert s2.next_sequence == 2
    assert s2.last_acked_sequence == 1


def test_batch_linger_timeout(batcher, record):
    batcher.append("t", 0, record)
    batches = batcher.drain_ready()
    assert len(batches) == 0

    time.sleep(0.015)
    batches = batcher.drain_ready()
    assert len(batches) == 1


def test_batcher_memory_limit():
    small_batcher = RecordBatcher(
        batch_size=1024,
        linger_ms=1000,
        max_batch_bytes=4096,
        memory_limit=200,
    )
    r = ProducerRecord(topic="t", key=b"k", value=b"v" * 100)
    fut1 = small_batcher.append("t", 0, r)
    assert fut1 is not None
    r2 = ProducerRecord(topic="t", key=b"k2", value=b"v" * 200)
    fut2 = small_batcher.append("t", 0, r2)
    assert fut2 is None


def test_compressor_batch_roundtrip():
    comp = Compressor(CompressionType.ZLIB)
    records = [b"record-one", b"record-two", b"record-three"]
    compressed = comp.compress_batch(records)
    decompressed = comp.decompress_batch(compressed)
    assert decompressed == records
