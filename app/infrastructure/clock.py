from __future__ import annotations

import time
from datetime import datetime, timezone


class SystemClock:
    def now_iso(self) -> str:
        return datetime.now(timezone.utc).isoformat()

    def monotonic(self) -> float:
        return time.monotonic()


class FakeClock:
    def __init__(self, start: str | None = None) -> None:
        if start is None:
            start = "2026-01-01T00:00:00+00:00"
        self._now = datetime.fromisoformat(start)
        self._mono = 0.0

    def now_iso(self) -> str:
        return self._now.isoformat()

    def monotonic(self) -> float:
        return self._mono

    def advance(self, seconds: float) -> None:
        self._now = self._now.fromtimestamp(self._now.timestamp() + seconds, tz=timezone.utc)
        self._mono += seconds
