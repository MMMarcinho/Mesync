import json
import threading
import urllib.request
from http.server import HTTPServer

from mesync.server import _Handler, _messages, _queues


def _start_server() -> tuple[HTTPServer, int]:
    server = HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    return server, port


def _post(url: str, body: dict) -> tuple[int, dict]:
    data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req) as r:
        return r.status, json.loads(r.read())


def _get(url: str) -> tuple[int, dict]:
    with urllib.request.urlopen(url) as r:
        return r.status, json.loads(r.read())


def _delete(url: str) -> tuple[int, dict]:
    req = urllib.request.Request(url, method="DELETE")
    with urllib.request.urlopen(req) as r:
        return r.status, json.loads(r.read())


def test_health():
    _messages.clear(); _queues.clear()
    server, port = _start_server()
    try:
        status, body = _get(f"http://127.0.0.1:{port}/health")
        assert status == 200
        assert body["status"] == "ok"
    finally:
        server.shutdown()


def test_post_and_pull_broadcast():
    _messages.clear(); _queues.clear()
    server, port = _start_server()
    base = f"http://127.0.0.1:{port}"
    try:
        # Register host-b by polling (empty)
        _get(f"{base}/messages?host=host-b")

        # host-a posts a message (broadcast)
        status, body = _post(f"{base}/messages", {
            "id": "msg-1", "type": "t", "source": "host-a",
            "priority": "normal", "created_at": "2024-01-01T00:00:00+00:00",
            "payload": {},
        })
        assert status == 202

        # host-b should receive it
        _, data = _get(f"{base}/messages?host=host-b")
        assert len(data["messages"]) == 1
        assert data["messages"][0]["id"] == "msg-1"

        # host-a should NOT receive its own broadcast
        _, data = _get(f"{base}/messages?host=host-a")
        assert data["messages"] == []
    finally:
        server.shutdown()


def test_targeted_message():
    _messages.clear(); _queues.clear()
    server, port = _start_server()
    base = f"http://127.0.0.1:{port}"
    try:
        _get(f"{base}/messages?host=host-b")
        _get(f"{base}/messages?host=host-c")

        _post(f"{base}/messages", {
            "id": "msg-2", "type": "t", "source": "host-a", "target": "host-b",
            "priority": "normal", "created_at": "2024-01-01T00:00:00+00:00",
            "payload": {},
        })

        _, data_b = _get(f"{base}/messages?host=host-b")
        _, data_c = _get(f"{base}/messages?host=host-c")
        assert len(data_b["messages"]) == 1
        assert data_c["messages"] == []
    finally:
        server.shutdown()


def test_ack_removes_message():
    _messages.clear(); _queues.clear()
    server, port = _start_server()
    base = f"http://127.0.0.1:{port}"
    try:
        _get(f"{base}/messages?host=host-b")
        _post(f"{base}/messages", {
            "id": "msg-3", "type": "t", "source": "host-a",
            "priority": "normal", "created_at": "2024-01-01T00:00:00+00:00",
            "payload": {},
        })
        _delete(f"{base}/messages/msg-3/ack?host=host-b")

        _, data = _get(f"{base}/messages?host=host-b")
        assert data["messages"] == []
    finally:
        server.shutdown()
