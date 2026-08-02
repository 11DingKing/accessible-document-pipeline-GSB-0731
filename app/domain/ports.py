"""Ports: the interfaces the domain depends on.

Implementations (SQLite, fakes, real OCR SDKs) live in app.adapters.
The domain never imports FastAPI or a concrete supplier SDK.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from .models import Document, Job, Manifest, Page, PageArtifact, PageAttempt, PageKind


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


@dataclass(frozen=True)
class AttemptOutcome:
    """Result of a fenced page-attempt completion.

    status "REJECTED" means a late write was refused; reason is one of
    "UNKNOWN_ATTEMPT" | "ATTEMPT_CLOSED" | "LEASE_LOST" | "STALE_INPUT" |
    "INPUT_MISMATCH". Rejections never touch the stored artifact.
    """

    status: str  # "SUCCEEDED" | "FAILED" | "REJECTED"
    attempt: PageAttempt | None = None
    artifact: PageArtifact | None = None
    reason: str | None = None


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
    def get_page_artifact(
        self, document_id: str, page_id: str, version: str | None = None
    ) -> PageArtifact | None:
        """Latest artifact for the page, or the one for a specific redaction version."""
        ...
    def list_page_artifacts(self, document_id: str, version: str | None = None) -> list[PageArtifact]: ...
    def adopt_page_artifact(self, artifact: PageArtifact, target_version: str) -> PageArtifact:
        """Reuse an unchanged artifact under a new redaction version.

        Writes a row keyed by target_version with byte-identical content
        (no regeneration). Idempotent; raises ArtifactConflict on mismatch."""
        ...

    # page attempts (audit ledger with fencing)
    def begin_page_attempt(
        self,
        attempt: PageAttempt,
        now: float,
    ) -> PageAttempt | None:
        """Record a STARTED attempt. Fenced: returns None unless the job is
        RUNNING, owned by attempt.worker_id, and holding a valid lease."""
        ...
    def complete_page_attempt(
        self,
        attempt_id: str,
        worker_id: str,
        input_hash: str,
        artifact: PageArtifact,
        now: float,
    ) -> AttemptOutcome:
        """Atomically store the artifact and close the attempt — only if the
        attempt is still STARTED, the worker still owns a valid lease on the
        job, the job run epoch is unchanged, and the input hash matches.
        Otherwise the late write is rejected and the artifact left untouched."""
        ...
    def fail_page_attempt(
        self,
        attempt_id: str,
        worker_id: str,
        input_hash: str,
        error: str,
        now: float,
    ) -> AttemptOutcome:
        """Record a failed attempt (e.g. OCR timeout), with the same fencing."""
        ...
    def list_page_attempts(self, document_id: str, job_id: str | None = None) -> list[PageAttempt]: ...

    # manifest
    def publish_manifest(self, job_id: str, worker_id: str, manifest: Manifest) -> PublishOutcome:
        """Atomically publish the final manifest and mark the job SUCCEEDED.

        - keyed by (document_id, manifest_version): a new version coexists
          with older manifests, which stay immutable
        - the manifest row and its page-index rows are written in one
          transaction, so readers only ever see a complete manifest
        - returns CANCELLED (and publishes nothing) when the job was cancelled
        - returns LEASE_LOST when the worker no longer owns the job
        - when a manifest already exists for the same version, ADOPTS it
          instead of publishing a second one (ArtifactConflict on mismatch)
        """
        ...
    def get_manifest(self, document_id: str, version: str | None = None) -> Manifest | None:
        """The manifest for a version, or the latest published one."""
        ...


@runtime_checkable
class WorkerHooks(Protocol):
    """Test-orchestration hooks. Production uses NoopWorkerHooks.

    Tests implement these to inject crashes, cancellations and barriers at
    precise points without touching the domain code.
    """

    def before_page(self, job: Job, page: Page) -> None: ...
    def after_attempt_started(self, job: Job, attempt: PageAttempt) -> None: ...
    def after_page_saved(self, job: Job, artifact: PageArtifact) -> None: ...
    def before_publish(self, job: Job) -> None: ...


class NoopWorkerHooks:
    def before_page(self, job: Job, page: Page) -> None:  # noqa: D102
        return None

    def after_attempt_started(self, job: Job, attempt: PageAttempt) -> None:  # noqa: D102
        return None

    def after_page_saved(self, job: Job, artifact: PageArtifact) -> None:  # noqa: D102
        return None

    def before_publish(self, job: Job) -> None:  # noqa: D102
        return None
