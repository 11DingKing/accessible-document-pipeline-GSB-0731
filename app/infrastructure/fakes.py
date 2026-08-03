from __future__ import annotations

import threading
from typing import Callable

from app.domain.entities import ImageBlock, PageContent, TextBlock
from app.domain.enums import BlockRole
from app.domain.exceptions import OcrTimeoutError


def _text_blocks_from_catalog(text_pages: dict) -> dict[str, list[TextBlock]]:
    result: dict[str, list[TextBlock]] = {}
    for page_id, blocks in text_pages.items():
        result[page_id] = [
            TextBlock(
                block_id=b["blockId"],
                text=b["text"],
                role=BlockRole(b.get("role", "PARAGRAPH").lower()),
            )
            for b in blocks
        ]
    return result


class FakeConverter:
    def __init__(self, text_pages: dict | None = None) -> None:
        self.calls: list[tuple[str, str, str]] = []
        self._text_pages = _text_blocks_from_catalog(text_pages or {})

    def convert_page(self, document_id: str, page_id: str, kind: str) -> PageContent:
        self.calls.append((document_id, page_id, kind))
        if kind == "TEXT":
            return PageContent(
                page_id=page_id,
                text_blocks=list(self._text_pages.get(page_id, [])),
                image_blocks=[],
            )
        return PageContent(
            page_id=page_id,
            text_blocks=[],
            image_blocks=[
                ImageBlock(
                    block_id=f"img-{page_id}",
                    reference=page_id,
                    alt_text=None,
                )
            ],
        )


class FakeOcr:
    def __init__(self, outcomes: dict[str, dict[str, str]]) -> None:
        self._outcomes = outcomes
        self._attempts: dict[str, int] = {}
        self._lock = threading.Lock()
        self.blockers: dict[str, threading.Event] = {}
        self.before_call: Callable[[str, int], None] | None = None

    def _resolve(self, reference: str, attempt: int) -> str:
        spec = self._outcomes.get(reference, {})
        available = sorted(k for k in spec.keys() if k.startswith("attempt"))
        if not available:
            return ""
        key = f"attempt{attempt}"
        if key in spec:
            return spec[key]
        last = f"attempt{max(int(a[len('attempt'):]) for a in available)}"
        return spec[last]

    def extract_text(self, image_reference: str, *, attempt: int) -> str:
        with self._lock:
            self._attempts[image_reference] = attempt
        if self.before_call is not None:
            self.before_call(image_reference, attempt)
        blocker = None
        with self._lock:
            if image_reference in self.blockers:
                blocker = self.blockers[image_reference]
                del self.blockers[image_reference]
        if blocker is not None:
            blocker.wait()
        result = self._resolve(image_reference, attempt)
        if result == "TIMEOUT":
            raise OcrTimeoutError(f"OCR timeout on {image_reference} attempt {attempt}")
        return result

    def attempts_for(self, reference: str) -> int:
        with self._lock:
            return self._attempts.get(reference, 0)

    def release(self, reference: str) -> None:
        ev = self.blockers.get(reference)
        if ev is not None:
            ev.set()


class FaultInjectingStorage:
    def __init__(self, inner) -> None:
        self._inner = inner
        self.fail_manifest_publishes_remaining = 0
        self.fail_artifact_publishes_remaining = 0
        self.manifest_publish_attempts = 0
        self.artifact_publish_attempts = 0
        self.before_manifest_publish: Callable[[], None] | None = None
        self.before_artifact_store: Callable[[str], None] | None = None

    def store_artifact(self, key: str, data: bytes) -> str:
        self.artifact_publish_attempts += 1
        if self.before_artifact_store is not None:
            self.before_artifact_store(key)
        if self.fail_artifact_publishes_remaining > 0:
            self.fail_artifact_publishes_remaining -= 1
            raise RuntimeError("injected artifact storage failure")
        return self._inner.store_artifact(key, data)

    def artifact_exists(self, key: str) -> bool:
        return self._inner.artifact_exists(key)

    def store_manifest(self, key: str, data: bytes) -> str:
        self.manifest_publish_attempts += 1
        if self.before_manifest_publish is not None:
            self.before_manifest_publish()
        if self.fail_manifest_publishes_remaining > 0:
            self.fail_manifest_publishes_remaining -= 1
            raise RuntimeError("injected manifest storage crash")
        return self._inner.store_manifest(key, data)

    def manifest_exists(self, key: str) -> bool:
        return self._inner.manifest_exists(key)

    def get_manifest(self, key: str) -> bytes | None:
        return self._inner.get_manifest(key)

    def __getattr__(self, name):
        return getattr(self._inner, name)
