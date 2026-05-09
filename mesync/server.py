"""Central hub server — routes messages between hosts."""
import json
import logging
import threading
import uuid
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

log = logging.getLogger(__name__)

_lock = threading.Lock()
_messages: dict[str, dict] = {}               # id → message dict
_queues: dict[str, list[str]] = defaultdict(list)  # host → [msg_id, ...]


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args) -> None:  # silence default access log
        log.debug(fmt, *args)

    # ------------------------------------------------------------------
    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        host = _first(params.get("host"))

        if parsed.path == "/messages":
            if not host:
                return self._respond(400, {"error": "host param required"})
            with _lock:
                _queues.setdefault(host, [])  # register on first poll
                msgs = [_messages[i] for i in _queues[host] if i in _messages]
            self._respond(200, {"messages": msgs})

        elif parsed.path == "/health":
            self._respond(200, {"status": "ok"})

        else:
            self._respond(404, {"error": "not found"})

    # ------------------------------------------------------------------
    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path != "/messages":
            return self._respond(404, {"error": "not found"})

        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        try:
            msg = json.loads(body)
        except json.JSONDecodeError as e:
            return self._respond(400, {"error": str(e)})

        msg.setdefault("id", str(uuid.uuid4()))
        msg_id = msg["id"]
        source = msg.get("source", "")
        target = msg.get("target")  # None = broadcast

        with _lock:
            _messages[msg_id] = msg
            if target:
                _queues[target].append(msg_id)
            else:
                for host in list(_queues.keys()):
                    if host != source:
                        _queues[host].append(msg_id)

        self._respond(202, {"status": "accepted", "id": msg_id})

    # ------------------------------------------------------------------
    def do_DELETE(self) -> None:
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        host = _first(params.get("host"))

        # DELETE /messages/{id}/ack?host=<host>
        parts = parsed.path.strip("/").split("/")
        if len(parts) == 3 and parts[0] == "messages" and parts[2] == "ack":
            msg_id = parts[1]
            with _lock:
                if host and msg_id in (_queues.get(host) or []):
                    _queues[host].remove(msg_id)
                still_queued = any(msg_id in q for q in _queues.values())
                if not still_queued:
                    _messages.pop(msg_id, None)
            self._respond(200, {"status": "acked"})
        else:
            self._respond(404, {"error": "not found"})

    # ------------------------------------------------------------------
    def _respond(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def _first(values) -> str:
    return (values or [""])[0]


def run_server(host: str = "0.0.0.0", port: int = 8080) -> None:
    server = HTTPServer((host, port), _Handler)
    log.info("mesync server listening on %s:%d", host, port)
    server.serve_forever()
