import json
import tempfile
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PRIORITY_ORDER = {"high": 0, "normal": 1, "low": 2}


@dataclass
class Message:
    id: str
    type: str
    source: str
    priority: str
    created_at: str
    payload: dict[str, Any]
    target: str | None = None  # None = broadcast to all hosts

    @classmethod
    def create(
        cls,
        type: str,
        source: str,
        payload: dict[str, Any],
        priority: str = "normal",
        target: str | None = None,
    ) -> "Message":
        return cls(
            id=str(uuid.uuid4()),
            type=type,
            source=source,
            priority=priority,
            created_at=datetime.now(timezone.utc).isoformat(),
            payload=payload,
            target=target,
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Message":
        known = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        return cls(**{k: v for k, v in data.items() if k in known})

    @classmethod
    def from_file(cls, path: Path) -> "Message":
        return cls.from_dict(json.loads(path.read_text()))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def write_atomic(self, path: Path) -> None:
        """Write JSON to a temp file then atomically rename into place."""
        data = json.dumps(self.to_dict(), indent=2)
        with tempfile.NamedTemporaryFile("w", dir=path.parent, suffix=".tmp", delete=False) as f:
            f.write(data)
            tmp = Path(f.name)
        tmp.rename(path)

    def priority_key(self) -> int:
        return PRIORITY_ORDER.get(self.priority, 1)


def timestamp_filename(msg: Message) -> str:
    """Timestamp-prefixed filename gives ordered delivery by creation time."""
    ts = (
        msg.created_at.replace(":", "")
        .replace("-", "")
        .replace("+", "")
        .replace(".", "")[:15]
    )
    return f"{ts}_{msg.id}.json"
