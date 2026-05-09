import json
import logging
import urllib.error
import urllib.request

from .config import Config
from .message import Message, timestamp_filename

log = logging.getLogger(__name__)


def scan_and_send(config: Config) -> tuple[int, int]:
    """Scan outbox/, send messages sorted by priority+time, archive to sent/ or failed/."""
    files = list(config.outbox_dir.glob("*.json"))
    if not files:
        return 0, 0

    messages: list[tuple] = []
    for f in files:
        try:
            messages.append((f, Message.from_file(f)))
        except Exception as e:
            log.warning("Skipping malformed file %s: %s", f.name, e)

    messages.sort(key=lambda x: (x[1].priority_key(), x[1].created_at))

    sent = failed = 0
    for path, msg in messages:
        if _send(msg, config.server_url):
            path.rename(config.sent_dir / timestamp_filename(msg))
            sent += 1
        else:
            path.rename(config.failed_dir / path.name)
            failed += 1

    return sent, failed


def _send(msg: Message, server_url: str) -> bool:
    data = json.dumps(msg.to_dict()).encode()
    req = urllib.request.Request(
        f"{server_url}/messages",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status in (200, 201, 202)
    except Exception as e:
        log.error("Send failed for %s: %s", msg.id, e)
        return False
