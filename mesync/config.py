import os
import socket
from dataclasses import dataclass
from pathlib import Path


@dataclass
class Config:
    base_dir: Path
    server_url: str
    host_id: str
    poll_interval: int
    sent_ttl: int  # seconds

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            base_dir=Path(os.environ.get("MESYNC_BASE_DIR", "~/.daemon")).expanduser(),
            server_url=os.environ.get("MESYNC_SERVER_URL", "http://localhost:8080"),
            host_id=os.environ.get("MESYNC_HOST_ID", socket.gethostname()),
            poll_interval=int(os.environ.get("MESYNC_POLL_INTERVAL", "5")),
            sent_ttl=int(os.environ.get("MESYNC_SENT_TTL", str(24 * 3600))),
        )

    @property
    def outbox_dir(self) -> Path:
        return self.base_dir / "outbox"

    @property
    def inbox_dir(self) -> Path:
        return self.base_dir / "inbox"

    @property
    def sent_dir(self) -> Path:
        return self.base_dir / "sent"

    @property
    def failed_dir(self) -> Path:
        return self.base_dir / "failed"

    @property
    def hooks_dir(self) -> Path:
        return self.base_dir / "hooks"

    def ensure_dirs(self) -> None:
        for d in [self.outbox_dir, self.inbox_dir, self.sent_dir, self.failed_dir, self.hooks_dir]:
            d.mkdir(parents=True, exist_ok=True)
