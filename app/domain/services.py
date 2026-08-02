"""Application services: document setup, job lifecycle, and the worker.

Pure Python orchestration over the storage/converter/OCR/clock ports.
No FastAPI, no vendor SDKs, no I/O beyond the injected ports.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field

from .exceptions import (
    ArtifactConflict,
    ConversionError,
    DocumentNotFound,
    InvalidJobState,
    JobCancelled,
    JobNotFound,
    LeaseLost,
    OcrTimeoutError,
    UnknownRedactionVersion,
)
from .models import (
    Block,
    Document,
    Job,
    JobStatus,
    Manifest,
    Page,
    PageKind,
    TERMINAL_STATUSES,
    manifest_version_for,
)
from .ports import (
    ClockPort,
    ConverterPort,
    NoopWorkerHooks,
    OcrPort,
    StoragePort,
    WorkerHooks,
)
from .redaction import (
    resolve_redaction_version,
    rule_ancestors,
    rule_delta,
)
from .structuring import build_page_artifact, page_input_hash, sha256_hex


def _new_id() -> str:
    return uuid.uuid4().hex


class DocumentService:
    def __init__(self, storage: StoragePort):
        self._storage = storage

    def register_document(self, document_id: str, page_specs) -> Document:
        specs = list(page_specs)
        if not specs:
            raise ValueError("a document needs at least one page")
        page_ids = [spec[0] for spec in specs]
        if len(set(page_ids)) != len(page_ids):
            raise ValueError("page ids must be unique within a document")
        pages = tuple(
            Page(page_id=page_id, page_index=index, kind=PageKind(kind))
            for index, (page_id, kind) in enumerate(specs)
        )
        return self._storage.create_document(Document(document_id=document_id, pages=pages))

    def get_document(self, document_id: str) -> Document:
        document = self._storage.get_document(document_id)
        if document is None:
            raise DocumentNotFound(document_id)
        return document


@dataclass(frozen=True)
class PagePlan:
    """How a single page should be handled for a target redaction version."""

    page_id: str
    action: str  # DONE | REUSE | RERUN
    from_version: str | None = None


class RerunPlanner:
    """Decide, per page, whether work is already DONE, can REUSE an older
    artifact, or must RERUN for a target redaction version."""

    DONE = "DONE"
    REUSE = "REUSE"
    RERUN = "RERUN"

    def __init__(self, storage: StoragePort):
        self._storage = storage

    def plan(self, document_id: str, redaction_version: str | None) -> list[PagePlan]:
        version = resolve_redaction_version(redaction_version)
        document = self._storage.get_document(document_id)
        if document is None:
            raise DocumentNotFound(document_id)
        ancestors = rule_ancestors(version)
        plans: list[PagePlan] = []
        for page in document.pages:
            if self._storage.get_page_artifact(document_id, page.page_id, version) is not None:
                plans.append(PagePlan(page.page_id, self.DONE))
                continue
            reused_from: str | None = None
            for ancestor in ancestors:
                prior = self._storage.get_page_artifact(document_id, page.page_id, ancestor)
                if prior is None:
                    continue
                added, _removed = rule_delta(ancestor, version)
                # If none of the newly-masked types occur on this page, the
                # re-run would be byte-for-byte identical, so reuse the artifact.
                if not (added & frozenset(prior.matched_types)):
                    reused_from = ancestor
                    break
            if reused_from is not None:
                plans.append(PagePlan(page.page_id, self.REUSE, from_version=reused_from))
            else:
                plans.append(PagePlan(page.page_id, self.RERUN))
        return plans


@dataclass(frozen=True)
class JobView:
    job: Job
    pages_total: int
    pages_completed: int
    pending_alt_text: tuple[str, ...]
    redaction_version: str
    manifest_version: str
    manifest_hash: str | None


class JobService:
    def __init__(self, storage: StoragePort, clock: ClockPort):
        self._storage = storage
        self._clock = clock

    def submit(self, document_id: str, redaction_version: str | None = None) -> Job:
        if self._storage.get_document(document_id) is None:
            raise DocumentNotFound(document_id)
        version = resolve_redaction_version(redaction_version)
        now = self._clock.now()
        job = Job(
            job_id=_new_id(),
            document_id=document_id,
            status=JobStatus.QUEUED,
            redaction_version=version,
            attempts=0,
            created_at=now,
            updated_at=now,
        )
        return self._storage.create_job(job)

    def get_view(self, job_id: str) -> JobView:
        job = self._storage.get_job(job_id)
        if job is None:
            raise JobNotFound(job_id)
        document = self._storage.get_document(job.document_id)
        pages_total = len(document.pages) if document else 0
        artifacts = self._storage.list_page_artifacts(job.document_id, job.redaction_version)
        pending = tuple(a.page_id for a in artifacts if a.requires_alt_text)
        manifest_version = manifest_version_for(job.redaction_version)
        manifest = self._storage.get_manifest(job.document_id, manifest_version)
        return JobView(
            job=job,
            pages_total=pages_total,
            pages_completed=len(artifacts),
            pending_alt_text=pending,
            redaction_version=job.redaction_version,
            manifest_version=manifest_version,
            manifest_hash=manifest.manifest_hash if manifest else None,
        )

    def cancel(self, job_id: str) -> None:
        job = self._storage.get_job(job_id)
        if job is None:
            raise JobNotFound(job_id)
        if job.status in TERMINAL_STATUSES:
            raise InvalidJobState(f"cannot cancel job in status {job.status}")
        self._storage.cancel_job(job_id, self._clock.now())

    def retry(self, job_id: str) -> None:
        job = self._storage.get_job(job_id)
        if job is None:
            raise JobNotFound(job_id)
        if job.status != JobStatus.FAILED:
            raise InvalidJobState(f"cannot retry job in status {job.status}")
        self._storage.requeue_job(job_id, self._clock.now())

    def list_attempts(self, job_id: str):
        job = self._storage.get_job(job_id)
        if job is None:
            raise JobNotFound(job_id)
        return self._storage.list_page_attempts(job.document_id, job_id)

    def rerun_plan(self, document_id: str, redaction_version: str | None) -> list[PagePlan]:
        return RerunPlanner(self._storage).plan(document_id, redaction_version)


class Worker:
    """Leased, restart-safe worker that converts one job at a time."""

    def __init__(
        self,
        storage: StoragePort,
        converter: ConverterPort,
        ocr: OcrPort,
        clock: ClockPort,
        worker_id: str | None = None,
        lease_seconds: float = 30.0,
        renew_before_seconds: float = 10.0,
        hooks: WorkerHooks | None = None,
    ):
        self._storage = storage
        self._converter = converter
        self._ocr = ocr
        self._clock = clock
        self.worker_id = worker_id or _new_id()
        self._lease_seconds = lease_seconds
        self._renew_before = renew_before_seconds
        self._hooks = hooks or NoopWorkerHooks()

    def run_until_idle(self) -> None:
        while self.run_once():
            pass

    def run_once(self) -> bool:
        job = self._storage.claim_next_job(
            self.worker_id, self._clock.now(), self._lease_seconds
        )
        if job is None:
            return False
        try:
            self._process(job)
        except (JobCancelled, LeaseLost):
            # Another actor owns the outcome now; stop quietly.
            pass
        return True

    def _process(self, job: Job) -> None:
        document = self._storage.get_document(job.document_id)
        if document is None:
            self._fail(job, "document not found")
            return
        pages = {page.page_id: page for page in document.pages}
        plans = RerunPlanner(self._storage).plan(job.document_id, job.redaction_version)
        for plan in plans:
            page = pages[plan.page_id]
            self._check_cancelled(job)
            self._maybe_renew_lease(job)
            self._hooks.before_page(job.job_id, plan.page_id)
            if plan.action == RerunPlanner.DONE:
                self._hooks.after_page_saved(job.job_id, plan.page_id)
                continue
            if plan.action == RerunPlanner.REUSE:
                prior = self._storage.get_page_artifact(
                    job.document_id, plan.page_id, plan.from_version
                )
                adopted = _reversion(prior, job.redaction_version)
                self._storage.adopt_page_artifact(adopted)
                self._hooks.after_page_saved(job.job_id, plan.page_id)
                continue
            try:
                self._process_page(job, page)
            except (OcrTimeoutError, ConversionError) as exc:
                self._fail(job, f"{type(exc).__name__}: {exc}")
                return
        self._check_cancelled(job)
        self._hooks.before_publish(job.job_id)
        self._publish(job, document)

    def _process_page(self, job: Job, page: Page) -> None:
        existing = self._storage.get_page_artifact(
            job.document_id, page.page_id, job.redaction_version
        )
        if existing is not None:
            # Already produced (e.g. survived a crash/takeover); do not redo.
            self._hooks.after_page_saved(job.job_id, page.page_id)
            return
        input_hash = page_input_hash(page, job.redaction_version, job.attempts)
        try:
            attempt = self._storage.begin_page_attempt(
                job.job_id,
                page.page_id,
                self.worker_id,
                job.attempts,
                input_hash,
                self._clock.now(),
            )
        except ArtifactConflict as exc:
            # The fence refused to open an attempt: we no longer hold the lease
            # (job cancelled or taken over). Stop; the new owner drives the outcome.
            raise LeaseLost(str(exc)) from exc
        self._hooks.after_attempt_started(job.job_id, page.page_id)
        try:
            converted = self._converter.convert_page(job.document_id, page)
            if page.kind == PageKind.SCAN:
                text = self._ocr.recognize(converted.image_ref or page.page_id)
            else:
                text = converted.text
            artifact = build_page_artifact(
                job.document_id, page, text, job.redaction_version
            )
        except (OcrTimeoutError, ConversionError) as exc:
            self._storage.fail_page_attempt(
                attempt.attempt_id, input_hash, f"{type(exc).__name__}: {exc}", self._clock.now()
            )
            raise
        outcome = self._storage.complete_page_attempt(
            attempt.attempt_id, input_hash, artifact, self._clock.now()
        )
        if outcome.status == "REJECTED":
            # We lost the lease or our inputs went stale mid-page.
            raise LeaseLost(outcome.reason or "attempt rejected")
        self._hooks.after_page_saved(job.job_id, page.page_id)

    def _publish(self, job: Job, document: Document) -> None:
        version = job.redaction_version
        artifacts = self._storage.list_page_artifacts(job.document_id, version)
        by_page = {a.page_id: a for a in artifacts}
        if set(by_page) != {p.page_id for p in document.pages}:
            raise RuntimeError("cannot publish before every page has an artifact")
        ordered = sorted(artifacts, key=lambda a: a.page_index)
        page_entries = tuple(
            {"pageId": a.page_id, "pageIndex": a.page_index, "contentHash": a.content_hash}
            for a in ordered
        )
        outline = tuple(
            {"pageId": a.page_id, "blockId": b.block_id, "text": b.text, "level": b.level}
            for a in ordered
            for b in a.blocks
            if b.kind == "heading"
        )
        reading_order = tuple(
            f"{a.page_id}#{b.block_id}" for a in ordered for b in a.blocks
        )
        pending_alt_text = tuple(a.page_id for a in ordered if a.requires_alt_text)
        manifest_version = manifest_version_for(version)
        manifest_hash = sha256_hex(
            {
                "manifest_version": manifest_version,
                "document_id": job.document_id,
                "redaction_version": version,
                "page_entries": list(page_entries),
                "outline": list(outline),
                "reading_order": list(reading_order),
                "pending_alt_text": list(pending_alt_text),
            }
        )
        manifest = Manifest(
            manifest_id=_new_id(),
            document_id=job.document_id,
            manifest_version=manifest_version,
            redaction_version=version,
            page_entries=page_entries,
            outline=outline,
            reading_order=reading_order,
            pending_alt_text=pending_alt_text,
            manifest_hash=manifest_hash,
            published_at=self._clock.now(),
        )
        outcome = self._storage.publish_manifest(job.job_id, self.worker_id, manifest)
        if outcome.status == "CANCELLED":
            raise JobCancelled(job.job_id)
        if outcome.status == "LEASE_LOST":
            raise LeaseLost(job.job_id)

    def _check_cancelled(self, job: Job) -> None:
        current = self._storage.get_job(job.job_id)
        if current is not None and current.status == JobStatus.CANCELLED:
            raise JobCancelled(job.job_id)

    def _maybe_renew_lease(self, job: Job) -> None:
        current = self._storage.get_job(job.job_id)
        if (
            current is None
            or current.status != JobStatus.RUNNING
            or current.worker_id != self.worker_id
        ):
            raise LeaseLost(job.job_id)
        now = self._clock.now()
        if current.lease_expires_at is None or now >= current.lease_expires_at - self._renew_before:
            self._renew_lease(job)

    def _renew_lease(self, job: Job) -> None:
        renewed = self._storage.renew_lease(
            job.job_id, self.worker_id, self._clock.now(), self._lease_seconds
        )
        if not renewed:
            raise LeaseLost(job.job_id)

    def _fail(self, job: Job, error: str) -> None:
        self._storage.mark_job_failed(job.job_id, self.worker_id, error, self._clock.now())


def _reversion(artifact, redaction_version: str):
    """Clone a page artifact under a new redaction version (content unchanged)."""
    from dataclasses import replace

    if artifact.redaction_version == redaction_version:
        return artifact
    return replace(artifact, redaction_version=redaction_version)
