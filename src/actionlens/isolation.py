from __future__ import annotations

import contextvars
import threading
from collections.abc import Callable
from contextlib import suppress


class CancellationToken:
    """Cancellation is advisory. Callbacks must be non-blocking."""

    def __init__(self):
        self._lock = threading.Lock()
        self._cancelled = False
        self._callbacks = []

    @property
    def is_cancelled(self):
        return self._cancelled

    def on_cancel(self, callback: Callable[[], None]):
        with self._lock:
            if not self._cancelled:
                self._callbacks.append(callback)
                return
        callback()

    def cancel(self):
        with self._lock:
            self._cancelled = True
            callbacks, self._callbacks = self._callbacks, []
        for callback in callbacks:
            with suppress(Exception):
                callback()


current_token: contextvars.ContextVar[CancellationToken | None] = (
    contextvars.ContextVar("actionlens_token", default=None)
)
