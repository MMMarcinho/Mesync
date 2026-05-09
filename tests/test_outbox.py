import tempfile
from pathlib import Path
from unittest import mock

from mesync.config import Config
from mesync.message import Message, timestamp_filename
from mesync.outbox import scan_and_send


def _cfg(base_dir: str) -> Config:
    c = Config(
        base_dir=Path(base_dir),
        server_url="http://localhost:9999",
        host_id="test-host",
        poll_interval=5,
        sent_ttl=3600,
    )
    c.ensure_dirs()
    return c


def _queue(cfg: Config, **kwargs) -> tuple[Path, Message]:
    msg = Message.create(kwargs.get("type", "t"), "src", {}, kwargs.get("priority", "normal"))
    path = cfg.outbox_dir / timestamp_filename(msg)
    msg.write_atomic(path)
    return path, msg


def test_empty_outbox_returns_zeros():
    with tempfile.TemporaryDirectory() as d:
        cfg = _cfg(d)
        assert scan_and_send(cfg) == (0, 0)


def test_successful_send_moves_to_sent():
    with tempfile.TemporaryDirectory() as d:
        cfg = _cfg(d)
        path, _ = _queue(cfg)
        with mock.patch("mesync.outbox._send", return_value=True):
            sent, failed = scan_and_send(cfg)
        assert (sent, failed) == (1, 0)
        assert not path.exists()
        assert len(list(cfg.sent_dir.glob("*.json"))) == 1


def test_failed_send_moves_to_failed():
    with tempfile.TemporaryDirectory() as d:
        cfg = _cfg(d)
        path, _ = _queue(cfg)
        with mock.patch("mesync.outbox._send", return_value=False):
            sent, failed = scan_and_send(cfg)
        assert (sent, failed) == (0, 1)
        assert not path.exists()
        assert len(list(cfg.failed_dir.glob("*.json"))) == 1


def test_priority_ordering():
    """High-priority message should be sent before low-priority one."""
    call_order: list[str] = []

    with tempfile.TemporaryDirectory() as d:
        cfg = _cfg(d)
        _, low = _queue(cfg, priority="low")
        _, high = _queue(cfg, priority="high")

        def fake_send(msg, url):
            call_order.append(msg.priority)
            return True

        with mock.patch("mesync.outbox._send", side_effect=fake_send):
            scan_and_send(cfg)

    assert call_order == ["high", "low"]


def test_malformed_file_is_skipped():
    with tempfile.TemporaryDirectory() as d:
        cfg = _cfg(d)
        (cfg.outbox_dir / "bad.json").write_text("not json")
        with mock.patch("mesync.outbox._send", return_value=True):
            sent, failed = scan_and_send(cfg)
        assert sent == 0
