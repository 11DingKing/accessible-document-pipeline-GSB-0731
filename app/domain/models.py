"""Domain model for the accessible document pipeline.

Pure Python: no FastAPI, no vendor SDKs, no I/O.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum

# The manifest schema version is a function of the redaction rules version so
# that a rules upgrade produces a new, immutable manifest generation.
MANIFEST_VERSION = "artifact.v1"
MANIFEST_VERSIONS: dict[str, str] = {
    "R1": "artifact.v1",
    "R2": "artifact.v2",
}


def manifest_version_for(redaction_version: str) -> str:
    return MANIFEST_VERSIONS.get(redaction_version, MANIFEST_VERSION)


class PageKind(StrEnum):
    TEXT = "TEXT"
    SCAN = "SCAN"


class JobStatus(StrEnum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


SUCCEEDED = JobStatus.SUCCEEDED
FAILED = JobStatus.FAILED
CANCELLED = JobStatus.CANCELLED
TERMINAL_STATUSES = frozenset({JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED})


class AttemptStatus(StrEnum):
    STARTED = "STARTED"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    REJECTED = "REJECTED"


@dataclass(frozen=True)
class PageAttempt:
    """One recorded attempt at converting a single page."""

    attempt_id: str
    job_id: str
    document_id: str
    page_id: str
    worker_id: str
    ordinal: int
    job_run_epoch: int
    input_hash: str
    status: AttemptStatus
    error: str | None = None
    started_at: float = 0.0
    finished_at: float | None = None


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
    attempts: int = 0
    worker_id: str | None = None
    lease_expires_at: float | None = None
    error: str | None = None
    created_at: float = 0.0
    updated_at: float = 0.0


@dataclass(frozen=True)
class Block:
    """A reading-order block inside a page artifact."""

    block_id: str
    kind: str
    text: str
    level: int | None = None


@dataclass(frozen=True)
class PageArtifact:
    document_id: str
    page_id: str
    page_index: int
    kind: PageKind
    blocks: tuple[Block, ...]
    requires_alt_text: bool
    content_hash: str
    source_hash: str
    redaction_version: str
    matched_types: tuple[str, ...] = ()


@dataclass(frozen=True)
class Manifest:
    """Immutable, content-hashed description of a converted document."""

    manifest_id: str
    document_id: str
    manifest_version: str
    redaction_version: str
    page_entries: tuple[dict, ...]
    outline: tuple[dict, ...]
    reading_order: tuple[str, ...]
    pending_alt_text: tuple[str, ...]
    manifest_hash: str
    published_at: float
