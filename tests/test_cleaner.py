import os
import tempfile
import time
from pathlib import Path

from mesync.cleaner import clean_sent
from mesync.config import Config
from mesync.message import Message, timestamp_filename


def _cfg(base_dir: str, ttl: int = 60) -> Config:
    c = Config(
        base_dir=Path(base_dir),
        server_url="http://localhost:9999",
        host_id="test-host",
        poll_interval=5,
        sent_ttl=ttl,
    )
    c.ensure_dirs()
    return c


def _put_sent(cfg: Config) -> Path:
    msg = Message.create("t", "s", {})
    path = cfg.sent_dir / timestamp_filename(msg)
    msg.write_atomic(path)
    return path


def test_removes_expired_files():
    with tempfile.TemporaryDirectory() as d:
        cfg = _cfg(d, ttl=1)
        path = _put_sent(cfg)
        old = time.time() - 10
        os.utime(path, (old, old))
        assert clean_sent(cfg) == 1
        assert not path.exists()


def test_keeps_fresh_files():
    with tempfile.TemporaryDirectory() as d:
        cfg = _cfg(d, ttl=3600)
        path = _put_sent(cfg)
        assert clean_sent(cfg) == 0
        assert path.exists()


def test_empty_sent_returns_zero():
    with tempfile.TemporaryDirectory() as d:
        cfg = _cfg(d)
        assert clean_sent(cfg) == 0
