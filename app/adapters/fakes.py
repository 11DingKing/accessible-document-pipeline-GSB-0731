"""In-memory converter and OCR test doubles driven by the materials file.

These fakes never touch the network or a system OCR binary, so automated
tests stay hermetic. They can also script failures to exercise recovery.
"""
from __future__ import annotations

import threading
from collections.abc import Mapping, Sequence

from app.domain.exceptions import ConversionError, OcrTimeoutError
from app.domain.models import Page, PageKind
from app.domain.ports import ConvertedPage

TIMEOUT = "TIMEOUT"


class FakeConverter:
    """Returns text for TEXT pages and an image reference for SCAN pages."""

    def __init__(self, texts: Mapping[str, str] | None = None, failures: Sequence[str] = ()):
        self._texts = dict(texts or {})
        self._failures = set(failures)

    def convert_page(self, document_id: str, page: Page) -> ConvertedPage:
        if page.page_id in self._failures:
            raise ConversionError(f"converter failed for {page.page_id}")
        if page.kind == PageKind.SCAN:
            return ConvertedPage(text="", image_ref=page.page_id)
        return ConvertedPage(text=self._texts.get(page.page_id, ""), image_ref=None)


class FakeOcr:
    """Plays back a per-page script of OCR results.

    A script entry may be the sentinel ``TIMEOUT`` (raises OcrTimeoutError),
    an Exception instance (raised), or a string (returned). Consecutive calls
    advance through the script; the final entry repeats so retries succeed.
    """

    def __init__(self, scripts: Mapping[str, Sequence] | None = None):
        self._scripts = {k: list(v) for k, v in (scripts or {}).items()}
        self._calls: dict[str, int] = {}
        self._lock = threading.Lock()

    @classmethod
    def from_materials(cls, fake_ocr: Mapping[str, Mapping[str, str]]) -> "FakeOcr":
        scripts: dict[str, list] = {}
        for page_id, attempts in fake_ocr.items():
            script: list = []
            for _, value in sorted(attempts.items()):
                script.append(OcrTimeoutError(f"ocr timed out for {page_id}") if value == TIMEOUT else value)
            scripts[page_id] = script
        return cls(scripts)

    def recognize(self, image_ref: str) -> str:
        with self._lock:
            index = self._calls.get(image_ref, 0)
            self._calls[image_ref] = index + 1
            script = self._scripts.get(image_ref)
        if not script:
            return ""
        entry = script[min(index, len(script) - 1)]
        if isinstance(entry, Exception):
            raise entry
        return entry


def conversion_failure(page_id: str) -> ConversionError:
    return ConversionError(f"converter failed for {page_id}")
