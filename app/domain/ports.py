"""Port interfaces isolating the domain from converters, OCR, and storage.

Pure Python: no FastAPI, no vendor SDKs, no I/O.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from .models import (
    Document,
    Job,
    Manifest,
    Page,
    PageArtifact,
    PageAttempt,
    PageKind,
)


@dataclass(frozen=True)
class ConvertedPage:
    """A page as returned by the converter port."""

    text: str
    image_ref: str | None = None


@runtime_checkable
class ConverterPort(Protocol):
    def convert_page(self, document_id: str, page: Page) -> ConvertedPage:
        ...


@runtime_checkable
class OcrPort(Protocol):
    def recognize(self, image_ref: str) -> str:
        ...


@runtime_checkable
class ClockPort(Protocol):
    def now(self) -> float:
        ...


@dataclass(frozen=True)
class PublishOutcome:
    """Result of attempting to publish a manifest."""

    status: str  # PUBLISHED | ADOPTED | CANCELLED | LEASE_LOST
    manifest: Manifest | None = None


@dataclass(frozen=True)
class AttemptOutcome:
    """Result of attempting to commit a page attempt."""

    status: str  # SUCCEEDED | REJECTED
    attempt: PageAttempt | None = None
    artifact: PageArtifact | None = None
    reason: str | None = None


@runtime_checkable
class StoragePort(Protocol):
    """Persistence boundary: transactions, leases, and immutability live here."""

    def create_document(self, document: Document) -> Document:
        ...

    def get_document(self, document_id: str) -> Document | None:
        ...

    def create_job(self, job: Job) -> Job:
        ...

    def get_job(self, job_id: str) -> Job | None:
        ...

    def claim_next_job(self, worker_id: str, now: float, lease_seconds: float) -> Job | None:
        ...

    def renew_lease(self, job_id: str, worker_id: str, now: float, lease_seconds: float) -> bool:
        ...

    def mark_job_failed(self, job_id: str, worker_id: str, error: str, now: float) -> bool:
        ...

    def cancel_job(self, job_id: str, now: float) -> Job | None:
        ...

    def requeue_job(self, job_id: str, now: float) -> Job | None:
        ...

    def get_page_artifact(
        self, document_id: str, page_id: str, artifact_version: str
    ) -> PageArtifact | None:
        ...

    def list_page_artifacts(
        self, document_id: str, artifact_version: str | None = None
    ) -> tuple[PageArtifact, ...]:
        ...

    def adopt_page_artifact(self, artifact: PageArtifact) -> PageArtifact:
        ...

    def begin_page_attempt(
        self, job_id: str, page_id: str, worker_id: str, job_run_epoch: int,
        input_hash: str, now: float,
    ) -> PageAttempt:
        ...

    def complete_page_attempt(
        self, attempt_id: str, input_hash: str, artifact: PageArtifact, now: float
    ) -> AttemptOutcome:
        ...

    def fail_page_attempt(
        self, attempt_id: str, input_hash: str, error: str, now: float
    ) -> AttemptOutcome:
        ...

    def list_page_attempts(
        self, document_id: str, job_id: str | None = None
    ) -> tuple[PageAttempt, ...]:
        ...

    def publish_manifest(self, job_id: str, worker_id: str, manifest: Manifest) -> PublishOutcome:
        ...

    def get_manifest(
        self, document_id: str, manifest_version: str | None = None
    ) -> Manifest | None:
        ...


class WorkerHooks(Protocol):
    """Instrumentation seams used by fault-injection test doubles."""

    def before_page(self, job_id: str, page_id: str) -> None:
        ...

    def after_attempt_started(self, job_id: str, page_id: str) -> None:
        ...

    def after_page_saved(self, job_id: str, page_id: str) -> None:
        ...

    def before_publish(self, job_id: str) -> None:
        ...


class NoopWorkerHooks:
    def before_page(self, job_id: str, page_id: str) -> None:
        pass

    def after_attempt_started(self, job_id: str, page_id: str) -> None:
        pass

    def after_page_saved(self, job_id: str, page_id: str) -> None:
        pass

    def before_publish(self, job_id: str) -> None:
        pass
