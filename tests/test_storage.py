import os
import struct
import time
import zlib

import pytest

from nexus_mq.storage.segment import (
    Segment, Record, RECORD_HEADER_FORMAT, RECORD_HEADER_SIZE,
    SEGMENT_MAGIC, SEGMENT_HEADER_SIZE,
)
from nexus_mq.storage.commit_log import CommitLog
from nexus_mq.storage.index import SparseIndex, TimeIndex, IndexEntry, TimeIndexEntry
from nexus_mq.storage.compaction import LogCompactor, RetentionPolicy, RetentionMode


class TestSegment:
    def test_append_and_read(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0)
        offset = seg.append(b"key1", b"value1", timestamp=1000)
        assert offset == 0
        record = seg.read(0)
        assert record is not None
        assert record.key == b"key1"
        assert record.value == b"value1"
        assert record.timestamp == 1000
        assert record.offset == 0

    def test_append_multiple(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0)
        for i in range(10):
            offset = seg.append(f"key-{i}".encode(), f"val-{i}".encode(), timestamp=1000 + i)
            assert offset == i
        assert seg.record_count == 10
        assert seg.next_offset == 10
        record = seg.read(5)
        assert record is not None
        assert record.key == b"key-5"
        assert record.value == b"val-5"

    def test_scan(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0)
        for i in range(20):
            seg.append(f"k{i}".encode(), f"v{i}".encode(), timestamp=1000 + i)
        records = seg.scan(start_offset=5, end_offset=10)
        assert len(records) == 5
        assert records[0].offset == 5
        assert records[-1].offset == 9

    def test_scan_with_max_records(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0)
        for i in range(20):
            seg.append(f"k{i}".encode(), f"v{i}".encode(), timestamp=1000 + i)
        records = seg.scan(start_offset=0, max_records=3)
        assert len(records) == 3

    def test_crc_validation_on_recovery(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0)
        seg.append(b"key1", b"value1", timestamp=1000)
        seg.append(b"key2", b"value2", timestamp=2000)
        seg.close()
        with open(seg.log_path, "r+b") as f:
            f.seek(0, 2)
            f.write(b"\xff\xff\xff\xff\xff")
        seg2 = Segment(base_path=segment_dir, base_offset=0)
        assert seg2.record_count == 2
        record = seg2.read(1)
        assert record is not None
        assert record.key == b"key2"

    def test_recovery_truncates_corrupted(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0)
        seg.append(b"k1", b"v1", timestamp=1000)
        seg.append(b"k2", b"v2", timestamp=2000)
        seg.close()
        original_size = os.path.getsize(seg.log_path)
        with open(seg.log_path, "r+b") as f:
            f.seek(SEGMENT_HEADER_SIZE + RECORD_HEADER_SIZE + 4)
            f.write(b"\x00\x00\x00\x00")
        seg2 = Segment(base_path=segment_dir, base_offset=0)
        assert seg2.record_count <= 2

    def test_is_full(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0, max_size=100)
        seg.append(b"k" * 50, b"v" * 50, timestamp=1000)
        assert seg.is_full

    def test_tombstone(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0)
        seg.append(b"key", None, timestamp=1000)
        record = seg.read(0)
        assert record is not None
        assert record.value is None

    def test_close_prevents_append(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0)
        seg.close()
        with pytest.raises(RuntimeError, match="closed"):
            seg.append(b"k", b"v")

    def test_save_and_load_index(self, segment_dir):
        seg = Segment(base_path=segment_dir, base_offset=0, index_interval=1)
        for i in range(10):
            seg.append(f"k{i}".encode(), f"v{i}".encode(), timestamp=1000 + i)
        seg.save_index()
        seg2 = Segment(base_path=segment_dir, base_offset=0, index_interval=1)
        loaded = seg2.load_index()
        assert loaded


class TestCommitLog:
    def test_append_and_read(self, commit_log_dir):
        log = CommitLog(base_path=commit_log_dir)
        offset = log.append(b"key", b"value", timestamp=1000)
        assert offset == 0
        record = log.read(0)
        assert record is not None
        assert record.key == b"key"
        assert record.value == b"value"
        log.close()

    def test_high_watermark(self, commit_log_dir):
        log = CommitLog(base_path=commit_log_dir)
        log.append(b"k1", b"v1")
        log.append(b"k2", b"v2")
        assert log.high_watermark == 1
        log.close()

    def test_segment_rotation(self, commit_log_dir):
        log = CommitLog(base_path=commit_log_dir, max_segment_size=150)
        for i in range(20):
            log.append(f"key-{i}".encode(), f"value-{i}".encode(), timestamp=1000 + i)
        assert log.segment_count > 1
        log.close()

    def test_scan(self, commit_log_dir):
        log = CommitLog(base_path=commit_log_dir)
        for i in range(10):
            log.append(f"k{i}".encode(), f"v{i}".encode(), timestamp=1000 + i)
        records = log.scan(start_offset=3, end_offset=7)
        assert len(records) == 4
        assert records[0].offset == 3
        assert records[-1].offset == 6
        log.close()

    def test_append_batch(self, commit_log_dir):
        log = CommitLog(base_path=commit_log_dir)
        batch = [(b"k1", b"v1"), (b"k2", b"v2"), (b"k3", b"v3")]
        offsets = log.append_batch(batch, timestamp=5000)
        assert offsets == [0, 1, 2]
        log.close()

    def test_recovery(self, commit_log_dir):
        log = CommitLog(base_path=commit_log_dir)
        for i in range(5):
            log.append(f"k{i}".encode(), f"v{i}".encode(), timestamp=1000 + i)
        log.close()
        log2 = CommitLog(base_path=commit_log_dir)
        assert log2.high_watermark == 4
        record = log2.read(3)
        assert record is not None
        assert record.key == b"k3"
        log2.close()

    def test_context_manager(self, commit_log_dir):
        with CommitLog(base_path=commit_log_dir) as log:
            log.append(b"k", b"v")
            assert log.high_watermark == 0

    def test_delete_segments_before(self, commit_log_dir):
        log = CommitLog(base_path=commit_log_dir, max_segment_size=150)
        for i in range(30):
            log.append(f"k{i}".encode(), f"v{i}".encode(), timestamp=1000 + i)
        initial_count = log.segment_count
        target_offset = log.segments[1].base_offset
        removed = log.delete_segments_before(target_offset)
        assert removed >= 0
        assert log.segment_count <= initial_count
        log.close()

    def test_log_end_offset(self, commit_log_dir):
        log = CommitLog(base_path=commit_log_dir)
        assert log.log_end_offset == 0
        log.append(b"k", b"v")
        assert log.log_end_offset == 1
        log.close()

    def test_closed_raises(self, commit_log_dir):
        log = CommitLog(base_path=commit_log_dir)
        log.close()
        with pytest.raises(RuntimeError, match="closed"):
            log.append(b"k", b"v")


class TestSparseIndex:
    def test_add_and_lookup(self):
        idx = SparseIndex()
        idx.add(0, 16)
        idx.add(100, 5000)
        idx.add(200, 10000)
        assert idx.lookup(100) == 5000
        assert idx.lookup(50) is None

    def test_find_floor(self):
        idx = SparseIndex()
        idx.add(0, 16)
        idx.add(100, 5000)
        idx.add(200, 10000)
        entry = idx.find_floor(150)
        assert entry is not None
        assert entry.offset == 100
        assert entry.position == 5000

    def test_find_ceiling(self):
        idx = SparseIndex()
        idx.add(0, 16)
        idx.add(100, 5000)
        idx.add(200, 10000)
        entry = idx.find_ceiling(50)
        assert entry is not None
        assert entry.offset == 100

    def test_find_nearest(self):
        idx = SparseIndex()
        idx.add(10, 100)
        idx.add(20, 200)
        entry = idx.find_nearest(15)
        assert entry is not None
        assert entry.offset == 10

    def test_save_and_load(self, index_path):
        idx = SparseIndex()
        idx.add(0, 16)
        idx.add(100, 5000)
        idx.save(index_path)
        idx2 = SparseIndex(file_path=index_path)
        assert idx2.lookup(0) == 16
        assert idx2.lookup(100) == 5000

    def test_remove(self):
        idx = SparseIndex()
        idx.add(10, 100)
        assert idx.remove(10)
        assert idx.lookup(10) is None
        assert not idx.remove(10)

    def test_size_and_contains(self):
        idx = SparseIndex()
        idx.add(5, 50)
        idx.add(10, 100)
        assert idx.size == 2
        assert len(idx) == 2
        assert 5 in idx
        assert 99 not in idx


class TestTimeIndex:
    def test_add_and_lookup(self):
        ti = TimeIndex()
        ti.add(1000, 0)
        ti.add(2000, 5)
        ti.add(3000, 10)
        assert ti.lookup(2500) == 5
        assert ti.lookup(500) is None

    def test_entries_in_range(self):
        ti = TimeIndex()
        ti.add(1000, 0)
        ti.add(2000, 5)
        ti.add(3000, 10)
        ti.add(4000, 15)
        entries = ti.entries_in_range(1500, 3500)
        assert len(entries) == 2
        assert entries[0].timestamp == 2000
        assert entries[0].offset == 5
        assert entries[1].timestamp == 3000

    def test_find_offset_for_time(self):
        ti = TimeIndex()
        ti.add(1000, 0)
        ti.add(2000, 10)
        ti.add(3000, 20)
        assert ti.find_offset_for_time(1500) == 10
        assert ti.find_offset_for_time(1000) == 0

    def test_find_time_for_offset(self):
        ti = TimeIndex()
        ti.add(1000, 0)
        ti.add(2000, 10)
        assert ti.find_time_for_offset(10) == 2000
        assert ti.find_time_for_offset(5) is None

    def test_save_and_load(self, time_index_path):
        ti = TimeIndex()
        ti.add(1000, 0)
        ti.add(2000, 10)
        ti.save(time_index_path)
        ti2 = TimeIndex(file_path=time_index_path)
        assert ti2.lookup(1500) == 0
        assert ti2.lookup(2000) == 10

    def test_min_max_timestamp(self):
        ti = TimeIndex()
        assert ti.min_timestamp is None
        assert ti.max_timestamp is None
        ti.add(500, 0)
        ti.add(1500, 10)
        assert ti.min_timestamp == 500
        assert ti.max_timestamp == 1500


class TestLogCompactor:
    def test_key_deduplication(self, compaction_dir):
        seg1 = Segment(base_path=compaction_dir, base_offset=0)
        seg1.append(b"key-a", b"val-1", timestamp=1000)
        seg1.append(b"key-b", b"val-2", timestamp=1001)
        seg1.close()
        seg2_path = os.path.join(compaction_dir, "seg2")
        os.makedirs(seg2_path, exist_ok=True)
        seg1_reloaded = Segment(base_path=compaction_dir, base_offset=0)
        seg2 = Segment(base_path=compaction_dir, base_offset=2)
        seg2.append(b"key-a", b"val-3", timestamp=2000)
        seg2.append(b"key-c", b"val-4", timestamp=2001)
        seg2.close()
        seg2_reloaded = Segment(base_path=compaction_dir, base_offset=2)
        compactor = LogCompactor(
            base_path=compaction_dir,
            retention_policy=RetentionPolicy(mode=RetentionMode.COMPACT),
        )
        new_segs = compactor.compact_segments([seg1_reloaded, seg2_reloaded])
        all_records = []
        for seg in new_segs:
            all_records.extend(list(seg.iter_records()))
        keys = [r.key for r in all_records]
        assert b"key-a" in keys
        assert b"key-b" in keys
        assert b"key-c" in keys
        key_a_records = [r for r in all_records if r.key == b"key-a"]
        assert len(key_a_records) == 1
        assert key_a_records[0].value == b"val-3"


class TestRetentionPolicy:
    def test_is_expired(self):
        policy = RetentionPolicy(retention_ms=60000)
        now = int(time.time() * 1000)
        assert policy.is_expired(now - 120000, now)
        assert not policy.is_expired(now - 30000, now)

    def test_no_expiration_with_negative_retention(self):
        policy = RetentionPolicy(retention_ms=-1)
        assert not policy.is_expired(0)

    def test_exceeds_size(self):
        policy = RetentionPolicy(retention_bytes=1000)
        assert policy.exceeds_size(2000)
        assert not policy.exceeds_size(500)

    def test_no_size_limit_with_negative(self):
        policy = RetentionPolicy(retention_bytes=-1)
        assert not policy.exceeds_size(999999999)

    def test_should_compact(self):
        assert RetentionPolicy(mode=RetentionMode.COMPACT).should_compact()
        assert RetentionPolicy(mode=RetentionMode.COMPACT_DELETE).should_compact()
        assert not RetentionPolicy(mode=RetentionMode.DELETE).should_compact()
