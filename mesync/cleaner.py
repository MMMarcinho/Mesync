import logging
import time

from .config import Config

log = logging.getLogger(__name__)


def clean_sent(config: Config) -> int:
    """Remove sent/ files older than config.sent_ttl seconds."""
    cutoff = time.time() - config.sent_ttl
    removed = 0
    for f in config.sent_dir.glob("*.json"):
        if f.stat().st_mtime < cutoff:
            f.unlink()
            removed += 1
    if removed:
        log.info("Cleaned %d expired sent file(s)", removed)
    return removed
