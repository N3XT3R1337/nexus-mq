import os
import shutil
import tempfile

import pytest


@pytest.fixture
def tmp_dir(tmp_path):
    yield tmp_path
    if tmp_path.exists():
        shutil.rmtree(tmp_path, ignore_errors=True)


@pytest.fixture
def segment_dir(tmp_dir):
    seg_path = tmp_dir / "segments"
    seg_path.mkdir(parents=True, exist_ok=True)
    return str(seg_path)


@pytest.fixture
def commit_log_dir(tmp_dir):
    log_path = tmp_dir / "commit_log"
    log_path.mkdir(parents=True, exist_ok=True)
    return str(log_path)


@pytest.fixture
def raft_log_path(tmp_dir):
    return str(tmp_dir / "raft.log")


@pytest.fixture
def index_path(tmp_dir):
    return str(tmp_dir / "sparse.index")


@pytest.fixture
def time_index_path(tmp_dir):
    return str(tmp_dir / "time.index")


@pytest.fixture
def compaction_dir(tmp_dir):
    comp_path = tmp_dir / "compaction"
    comp_path.mkdir(parents=True, exist_ok=True)
    return str(comp_path)


@pytest.fixture
def sample_message():
    return {
        "topic": "test-topic",
        "partition": 0,
        "key": "test-key",
        "value": "test-value",
        "timestamp": 1234567890,
    }


@pytest.fixture
def sample_messages():
    return [
        {"key": f"key-{i}", "value": f"value-{i}", "seq": i}
        for i in range(10)
    ]


@pytest.fixture
def large_payload():
    return b"X" * (1024 * 1024)


