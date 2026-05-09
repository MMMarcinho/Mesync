import json
import tempfile
from pathlib import Path

from mesync.message import Message, timestamp_filename


def test_create_sets_required_fields():
    msg = Message.create("task.event", "host-a", {"key": "val"})
    assert msg.type == "task.event"
    assert msg.source == "host-a"
    assert msg.priority == "normal"
    assert len(msg.id) == 36
    assert msg.target is None


def test_create_with_target_and_priority():
    msg = Message.create("ping", "src", {}, priority="high", target="host-b")
    assert msg.priority == "high"
    assert msg.target == "host-b"


def test_atomic_write_and_roundtrip():
    msg = Message.create("test.type", "src", {"x": 1})
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "msg.json"
        msg.write_atomic(path)
        assert path.exists()
        loaded = Message.from_file(path)
        assert loaded.id == msg.id
        assert loaded.payload == {"x": 1}


def test_atomic_write_no_partial_file():
    """Temp file must not remain if rename succeeds."""
    msg = Message.create("t", "s", {})
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "msg.json"
        msg.write_atomic(path)
        tmp_files = list(Path(d).glob("*.tmp"))
        assert tmp_files == []


def test_from_dict_ignores_unknown_keys():
    data = {
        "id": "abc",
        "type": "t",
        "source": "s",
        "priority": "low",
        "created_at": "2024-01-01T00:00:00+00:00",
        "payload": {},
        "unknown_future_field": "ignored",
    }
    msg = Message.from_dict(data)
    assert msg.id == "abc"


def test_timestamp_filename_format():
    msg = Message.create("t", "s", {})
    name = timestamp_filename(msg)
    assert name.endswith(f"_{msg.id}.json")
    # Timestamp prefix should be 15 chars (YYYYMMDDTHHmmss)
    prefix = name.split("_")[0]
    assert len(prefix) == 15
    assert "T" in prefix


def test_priority_sort_order():
    high = Message.create("t", "s", {}, "high")
    normal = Message.create("t", "s", {}, "normal")
    low = Message.create("t", "s", {}, "low")
    msgs = sorted([low, normal, high], key=lambda m: m.priority_key())
    assert [m.priority for m in msgs] == ["high", "normal", "low"]
