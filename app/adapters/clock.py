"""Clock adapters: a real wall clock and a deterministic test clock."""
from __future__ import annotations

import threading
import time


class SystemClock:
    def now(self) -> float:
        return time.time()


class MutableClock:
    """A monotonic-ish clock the tests can advance by hand."""

    def __init__(self, start: float = 1_000_000.0):
        self._value = start
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._value

    def advance(self, seconds: float) -> float:
        with self._lock:
            self._value += seconds
            return self._value
