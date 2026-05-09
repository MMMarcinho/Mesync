import argparse
import json
import logging
import socket
import sys

from .config import Config
from .message import Message, timestamp_filename


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="mesync",
        description="Lightweight, filesystem-native cross-machine message sync daemon",
    )
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    sub = parser.add_subparsers(dest="cmd", required=True)

    # ── start ──────────────────────────────────────────────────────────
    sub.add_parser("start", help="Start the sync daemon")

    # ── serve ──────────────────────────────────────────────────────────
    p_serve = sub.add_parser("serve", help="Start the central hub server")
    p_serve.add_argument("--host", default="0.0.0.0")
    p_serve.add_argument("--port", type=int, default=8080)

    # ── send ───────────────────────────────────────────────────────────
    p_send = sub.add_parser("send", help="Queue a message into the outbox")
    p_send.add_argument("type", help="Message type, e.g. task.event")
    p_send.add_argument("--source", default=socket.gethostname(), help="Source identifier")
    p_send.add_argument("--target", default=None, help="Target host (omit for broadcast)")
    p_send.add_argument(
        "--priority", choices=["high", "normal", "low"], default="normal"
    )
    p_send.add_argument("--payload", default="{}", help="JSON payload string")

    # ── list ───────────────────────────────────────────────────────────
    p_list = sub.add_parser("list", help="List messages in a folder")
    p_list.add_argument("folder", choices=["inbox", "outbox", "sent", "failed"])

    # ── retry ──────────────────────────────────────────────────────────
    sub.add_parser("retry", help="Move failed messages back to the outbox")

    # ── flush ──────────────────────────────────────────────────────────
    p_flush = sub.add_parser("flush", help="Delete all messages from a folder")
    p_flush.add_argument("folder", choices=["inbox", "outbox", "sent", "failed"])

    args = parser.parse_args()

    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s %(levelname)-8s %(name)s %(message)s",
        datefmt="%H:%M:%S",
    )

    config = Config.from_env()
    config.ensure_dirs()

    dispatch = {
        "start": lambda: _cmd_start(config),
        "serve": lambda: _cmd_serve(args),
        "send": lambda: _cmd_send(args, config),
        "list": lambda: _cmd_list(args, config),
        "retry": lambda: _cmd_retry(config),
        "flush": lambda: _cmd_flush(args, config),
    }
    dispatch[args.cmd]()


# ── command implementations ────────────────────────────────────────────────

def _cmd_start(config: Config) -> None:
    from .daemon import Daemon
    Daemon(config).start()


def _cmd_serve(args) -> None:
    from .server import run_server
    run_server(args.host, args.port)


def _cmd_send(args, config: Config) -> None:
    try:
        payload = json.loads(args.payload)
    except json.JSONDecodeError as e:
        print(f"error: invalid payload JSON: {e}", file=sys.stderr)
        sys.exit(1)

    msg = Message.create(args.type, args.source, payload, args.priority, args.target)
    dest = config.outbox_dir / timestamp_filename(msg)
    msg.write_atomic(dest)
    print(f"queued {msg.id}  →  {dest}")


def _cmd_list(args, config: Config) -> None:
    folder: object = getattr(config, f"{args.folder}_dir")
    files = sorted(folder.glob("*.json"))  # type: ignore[union-attr]
    if not files:
        print(f"no messages in {args.folder}/")
        return
    for f in files:
        try:
            msg = Message.from_file(f)
            target = f"→ {msg.target}" if msg.target else "(broadcast)"
            print(f"  {f.name}  [{msg.priority:6s}] {msg.type}  {msg.source} {target}  {msg.created_at}")
        except Exception:
            print(f"  {f.name}  (malformed)")


def _cmd_retry(config: Config) -> None:
    files = list(config.failed_dir.glob("*.json"))
    if not files:
        print("no failed messages")
        return
    for f in files:
        f.rename(config.outbox_dir / f.name)
    print(f"moved {len(files)} message(s) back to outbox/")


def _cmd_flush(args, config: Config) -> None:
    folder = getattr(config, f"{args.folder}_dir")
    files = list(folder.glob("*.json"))
    for f in files:
        f.unlink()
    print(f"flushed {len(files)} message(s) from {args.folder}/")
