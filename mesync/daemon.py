import logging
import signal
import time

from .cleaner import clean_sent
from .config import Config
from .inbox import pull_and_store
from .outbox import scan_and_send

log = logging.getLogger(__name__)


class Daemon:
    def __init__(self, config: Config) -> None:
        self.config = config
        self._running = False

    def start(self) -> None:
        self.config.ensure_dirs()
        self._running = True
        signal.signal(signal.SIGTERM, self._handle_stop)
        signal.signal(signal.SIGINT, self._handle_stop)
        log.info(
            "mesync daemon started (host=%s server=%s interval=%ds)",
            self.config.host_id,
            self.config.server_url,
            self.config.poll_interval,
        )
        while self._running:
            self._tick()
            time.sleep(self.config.poll_interval)

    def _tick(self) -> None:
        try:
            sent, failed = scan_and_send(self.config)
            if sent or failed:
                log.info("outbox: sent=%d failed=%d", sent, failed)
        except Exception as e:
            log.error("outbox error: %s", e)

        try:
            received = pull_and_store(self.config)
            if received:
                log.info("inbox: received=%d", received)
        except Exception as e:
            log.error("inbox error: %s", e)

        try:
            clean_sent(self.config)
        except Exception as e:
            log.error("cleaner error: %s", e)

    def _handle_stop(self, *_) -> None:
        log.info("mesync daemon stopping")
        self._running = False
