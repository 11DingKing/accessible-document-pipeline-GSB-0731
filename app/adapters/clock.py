"""Clock adapters: system clock for production, mutable clock for tests."""

from __future__ import annotations

import threading
import time


class SystemClock:
    def now(self) -> float:
        return time.time()


class MutableClock:
    """Deterministic clock for tests; advance it to expire leases."""

    def __init__(self, start: float = 1_000.0) -> None:
        self._value = start
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._value

    def advance(self, seconds: float) -> None:
        with self._lock:
            self._value += seconds
