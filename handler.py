"""
LethesObserverHandler — stdlib logging.Handler that POSTs log events to a
lethes-observer server.

Non-blocking: uses a background daemon thread + bounded queue. All errors are
silently swallowed so it never disrupts the application.

Usage with lethes::

    import sys
    from handler import LethesObserverHandler
    from lethes import configure_logging

    h = LethesObserverHandler("http://localhost:7456")
    configure_logging(level="DEBUG", handlers=[h])

configure_logging() automatically attaches the structlog ProcessorFormatter
(JSON renderer) to any handler that has no formatter set, so the handler
receives correctly formatted JSON strings via self.format(record).

Usage without lethes (plain stdlib)::

    import logging
    from lethes.observability import make_formatter
    from handler import LethesObserverHandler

    h = LethesObserverHandler()
    h.setFormatter(make_formatter("json"))
    logging.getLogger("lethes").addHandler(h)
"""
from __future__ import annotations

import logging
import queue
import threading
import urllib.error
import urllib.request


class LethesObserverHandler(logging.Handler):
    """
    Async-safe logging handler that forwards structlog JSON events to a
    lethes-observer HTTP server.

    Parameters
    ----------
    url:
        Base URL of the lethes-observer server, e.g. ``"http://localhost:7456"``.
    queue_size:
        Maximum number of log records to buffer. Excess records are dropped
        silently (the calling thread never blocks).
    timeout:
        HTTP request timeout in seconds for each POST to /ingest.
    """

    def __init__(
        self,
        url: str = "http://localhost:7456",
        queue_size: int = 1000,
        timeout: float = 2.0,
    ) -> None:
        super().__init__()
        self._endpoint = url.rstrip("/") + "/ingest"
        self._timeout = timeout
        self._queue: queue.Queue[str | None] = queue.Queue(maxsize=queue_size)
        self._thread = threading.Thread(
            target=self._worker,
            daemon=True,
            name="lethes-observer",
        )
        self._thread.start()

    # ── logging.Handler interface ─────────────────────────────────────────────

    def emit(self, record: logging.LogRecord) -> None:
        """Called by the logging framework for every log event."""
        try:
            payload = self.format(record)  # JSON string via structlog formatter
            self._queue.put_nowait(payload)
        except queue.Full:
            pass  # drop silently — server may be down or backlogged
        except Exception:
            pass

    def close(self) -> None:
        """Flush remaining queued items and stop the worker thread gracefully."""
        try:
            self._queue.put(None, timeout=1.0)  # None sentinel → stop worker
            self._thread.join(timeout=3.0)
        except Exception:
            pass
        super().close()

    # ── Background worker ─────────────────────────────────────────────────────

    def _worker(self) -> None:
        while True:
            try:
                item = self._queue.get()
                if item is None:  # sentinel → shutdown
                    break
                self._post(item)
            except Exception:
                pass

    def _post(self, payload: str) -> None:
        try:
            data = payload.encode("utf-8")
            req = urllib.request.Request(
                self._endpoint,
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=self._timeout):
                pass
        except Exception:
            pass  # server down, network error, malformed JSON — ignore
