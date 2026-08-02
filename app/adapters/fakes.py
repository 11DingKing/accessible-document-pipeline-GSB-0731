"""Test doubles for the converter and OCR ports.

No network, no system OCR binary. Outcomes are scripted per page and per
attempt so tests can orchestrate timeouts, partial success and recovery.
The same doubles back the demo server (loaded from materials/).
"""

from __future__ import annotations

import threading
from collections.abc import Mapping, Sequence

from app.domain.exceptions import ConversionError, OcrTimeoutError
from app.domain.models import Page, PageKind
from app.domain.ports import ConvertedPage


class FakeConverter:
    """Scripted converter.

    ``texts`` maps page_id -> extracted text for TEXT pages (a deterministic
    default is used when unscripted). SCAN pages always yield an image_ref
    equal to their stable page_id. ``failures`` maps page_id -> exception to
    raise, simulating conversion failures.
    """

    def __init__(
        self,
        texts: Mapping[str, str] | None = None,
        failures: Mapping[str, Exception] | None = None,
    ) -> None:
        self._texts = dict(texts or {})
        self._failures = dict(failures or {})

    def convert_page(self, document_id: str, page: Page) -> ConvertedPage:
        failure = self._failures.get(page.page_id)
        if failure is not None:
            raise failure
        if page.kind is PageKind.SCAN:
            return ConvertedPage(page_id=page.page_id, kind=page.kind, image_ref=page.page_id)
        return ConvertedPage(
            page_id=page.page_id,
            kind=page.kind,
            text=self._texts.get(page.page_id, f"正文 {page.page_id}"),
        )


class FakeOcr:
    """Scripted OCR engine with per-page attempt counting.

    ``scripts`` maps page_id -> ordered outcomes; each outcome is either a
    string (recognized text) or an exception instance (raised, e.g.
    OcrTimeoutError). When calls exceed the script length the last outcome
    repeats, so "attempt1 timeout, attempt2 success" converges to success.
    """

    TIMEOUT = OcrTimeoutError("OCR timed out")

    def __init__(self, scripts: Mapping[str, Sequence[str | Exception]] | None = None) -> None:
        self._scripts: dict[str, list[str | Exception]] = {
            pid: list(outcomes) for pid, outcomes in (scripts or {}).items()
        }
        self._calls: dict[str, int] = {}
        self._lock = threading.Lock()

    @classmethod
    def from_materials(cls, fake_ocr: Mapping[str, Mapping[str, str]]) -> "FakeOcr":
        """Build from the materials format: {pageId: {attempt1: "TIMEOUT"|text, ...}}."""
        scripts: dict[str, list[str | Exception]] = {}
        for page_id, attempts in fake_ocr.items():
            outcomes: list[str | Exception] = []
            for key in sorted(attempts):  # attempt1, attempt2, ...
                value = attempts[key]
                outcomes.append(cls.TIMEOUT if value == "TIMEOUT" else value)
            scripts[page_id] = outcomes
        return cls(scripts)

    def recognize(self, image_ref: str) -> str:
        with self._lock:
            attempt = self._calls.get(image_ref, 0)
            self._calls[image_ref] = attempt + 1
        outcomes = self._scripts.get(image_ref)
        if not outcomes:
            return f"OCR文本 {image_ref}"
        outcome = outcomes[min(attempt, len(outcomes) - 1)]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def conversion_failure(message: str) -> ConversionError:
    return ConversionError(message)
