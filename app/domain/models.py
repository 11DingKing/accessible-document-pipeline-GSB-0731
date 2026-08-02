"""Domain model for the accessible document pipeline.

Pure Python: no FastAPI, no vendor SDKs, no I/O.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum

MANIFEST_VERSION = "artifact.v1"


class PageKind(StrEnum):
    TEXT = "TEXT"  # text can be extracted directly by the converter
    SCAN = "SCAN"  # image page, requires OCR and alt text


class JobStatus(StrEnum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


TERMINAL_STATUSES = {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED}


@dataclass(frozen=True)
class Page:
    page_id: str
    page_index: int
    kind: PageKind


@dataclass(frozen=True)
class Document:
    document_id: str
    pages: tuple[Page, ...]


@dataclass(frozen=True)
class Job:
    job_id: str
    document_id: str
    status: JobStatus
    redaction_version: str
    attempts: int
    worker_id: str | None
    lease_expires_at: float | None
    error: str | None
    created_at: float
    updated_at: float


@dataclass(frozen=True)
class Block:
    """A reading-order block inside a page artifact."""

    block_id: str
    kind: str  # "heading" | "paragraph"
    text: str
    level: int | None = None  # heading level, None for paragraphs


@dataclass(frozen=True)
class PageArtifact:
    document_id: str
    page_id: str
    page_index: int
    kind: PageKind
    blocks: tuple[Block, ...]
    requires_alt_text: bool
    content_hash: str


@dataclass(frozen=True)
class Manifest:
    """Immutable, content-hashed description of a converted document."""

    manifest_id: str
    document_id: str
    manifest_version: str
    redaction_version: str
    page_entries: tuple[dict, ...]  # [{pageId, pageIndex, contentHash}] in reading order
    outline: tuple[dict, ...]  # [{blockId, pageId, text, level}]
    reading_order: tuple[str, ...]  # block ids in document order
    pending_alt_text: tuple[str, ...]  # page ids still missing alt text
    manifest_hash: str
    published_at: float
