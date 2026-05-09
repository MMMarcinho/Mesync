import json
import logging
import os
import subprocess
import urllib.error
import urllib.request

from .config import Config
from .message import Message, timestamp_filename

log = logging.getLogger(__name__)


def pull_and_store(config: Config) -> int:
    """Pull messages from the server, write to inbox/, execute hooks."""
    url = f"{config.server_url}/messages?host={config.host_id}"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            data = json.loads(resp.read())
    except Exception as e:
        log.error("Pull failed: %s", e)
        return 0

    raw_list = data if isinstance(data, list) else data.get("messages", [])
    stored = 0
    for raw in raw_list:
        try:
            msg = Message.from_dict(raw)
            dest = config.inbox_dir / timestamp_filename(msg)
            if dest.exists():
                # Idempotent: already stored; still ack to clear server queue
                _ack(msg.id, config.server_url, config.host_id)
                continue
            msg.write_atomic(dest)
            _ack(msg.id, config.server_url, config.host_id)
            stored += 1
            _run_hook(msg, config)
        except Exception as e:
            log.warning("Failed to process message: %s", e)

    return stored


def _ack(msg_id: str, server_url: str, host_id: str) -> None:
    req = urllib.request.Request(
        f"{server_url}/messages/{msg_id}/ack?host={host_id}",
        method="DELETE",
    )
    try:
        urllib.request.urlopen(req, timeout=5)
    except Exception as e:
        log.warning("Ack failed for %s: %s", msg_id, e)


def _run_hook(msg: Message, config: Config) -> None:
    """Execute ~/.daemon/hooks/<message.type> with message JSON on stdin, if present."""
    hook = config.hooks_dir / msg.type
    if not (hook.is_file() and os.access(hook, os.X_OK)):
        return
    try:
        subprocess.run(
            [str(hook)],
            input=json.dumps(msg.to_dict()),
            text=True,
            timeout=30,
            check=False,
        )
    except Exception as e:
        log.warning("Hook %s failed for message %s: %s", hook.name, msg.id, e)
