"""Ports: the interfaces the domain depends on.

Implementations (SQLite, fakes, real OCR SDKs) live in app.adapters.
The domain never imports FastAPI or a concrete supplier SDK.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from .models import Document, Job, Manifest, Page, PageArtifact, PageKind


@dataclass(frozen=True)
class ConvertedPage:
    """Result of converting one source page.

    TEXT pages yield ``text`` directly; SCAN pages yield an ``image_ref``
    that must be handed to the OCR engine.
    """

    page_id: str
    kind: PageKind
    text: str | None = None
    image_ref: str | None = None


@runtime_checkable
class ConverterPort(Protocol):
    def convert_page(self, document_id: str, page: Page) -> ConvertedPage:
        """Extract raw content for one page. May raise ConversionError."""
        ...


@runtime_checkable
class OcrPort(Protocol):
    def recognize(self, image_ref: str) -> str:
        """Run OCR on an image reference. May raise OcrTimeoutError."""
        ...


@runtime_checkable
class ClockPort(Protocol):
    def now(self) -> float:
        """Current time in seconds (monotonic enough for leases)."""
        ...


@dataclass(frozen=True)
class PublishOutcome:
    """Result of an atomic manifest-publish attempt."""

    status: str  # "PUBLISHED" | "ADOPTED" | "CANCELLED" | "LEASE_LOST"
    manifest: Manifest | None = None


@runtime_checkable
class StoragePort(Protocol):
    """Persistence port. All multi-step writes must be atomic.

    Implementations must guarantee:
    - page artifacts are keyed by (document_id, page_id) and never duplicated
    - at most one manifest per document; old manifests are immutable
    - claim / cancel / publish transitions are atomic (safe under races)
    """

    # documents
    def create_document(self, document: Document) -> None: ...
    def get_document(self, document_id: str) -> Document | None: ...

    # jobs
    def create_job(self, job: Job) -> None: ...
    def get_job(self, job_id: str) -> Job | None: ...
    def claim_next_job(self, worker_id: str, now: float, lease_seconds: float) -> Job | None:
        """Atomically claim one QUEUED job, or take over a RUNNING job whose
        lease expired before ``now``. Returns None when nothing is claimable."""
        ...
    def renew_lease(self, job_id: str, worker_id: str, new_expires_at: float) -> bool:
        """Extend the lease; False when the worker no longer owns the job."""
        ...
    def mark_job_failed(self, job_id: str, worker_id: str, error: str, now: float) -> bool: ...
    def cancel_job(self, job_id: str, now: float) -> Job | None:
        """Atomically move a non-terminal job to CANCELLED.

        Returns the updated job, or None when the job does not exist or is
        already in a terminal state."""
        ...
    def requeue_job(self, job_id: str, now: float) -> Job | None:
        """Move a FAILED job back to QUEUED (retry). None if not FAILED/missing."""
        ...

    # page artifacts
    def get_page_artifact(self, document_id: str, page_id: str) -> PageArtifact | None: ...
    def list_page_artifacts(self, document_id: str) -> list[PageArtifact]: ...
    def save_page_artifact(self, artifact: PageArtifact) -> PageArtifact:
        """Idempotent insert keyed by (document_id, page_id).

        Returns the stored artifact. Raises ArtifactConflict if an artifact
        with different content already exists for the same page."""
        ...

    # manifest
    def publish_manifest(self, job_id: str, worker_id: str, manifest: Manifest) -> PublishOutcome:
        """Atomically publish the final manifest and mark the job SUCCEEDED.

        - returns CANCELLED (and publishes nothing) when the job was cancelled
        - returns LEASE_LOST when the worker no longer owns the job
        - when a manifest already exists for the document, ADOPTS it instead
          of publishing a second one (raises ArtifactConflict on hash mismatch)
        """
        ...
    def get_manifest(self, document_id: str) -> Manifest | None: ...


@runtime_checkable
class WorkerHooks(Protocol):
    """Test-orchestration hooks. Production uses NoopWorkerHooks.

    Tests implement these to inject crashes, cancellations and barriers at
    precise points without touching the domain code.
    """

    def before_page(self, job: Job, page: Page) -> None: ...
    def after_page_saved(self, job: Job, artifact: PageArtifact) -> None: ...
    def before_publish(self, job: Job) -> None: ...


class NoopWorkerHooks:
    def before_page(self, job: Job, page: Page) -> None:  # noqa: D102
        return None

    def after_page_saved(self, job: Job, artifact: PageArtifact) -> None:  # noqa: D102
        return None

    def before_publish(self, job: Job) -> None:  # noqa: D102
        return None
