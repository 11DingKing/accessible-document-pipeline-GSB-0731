"""Domain services: document registry, job lifecycle and the worker.

Pure orchestration over ports — no FastAPI, no SQLite, no OCR SDK here.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from .exceptions import (
    ArtifactConflict,
    ConversionError,
    DocumentNotFound,
    InvalidJobState,
    JobCancelled,
    JobNotFound,
    LeaseLost,
    OcrTimeoutError,
)
from .models import (
    TERMINAL_STATUSES,
    AttemptStatus,
    Document,
    Job,
    JobStatus,
    Manifest,
    Page,
    PageArtifact,
    PageAttempt,
    PageKind,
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
from .redaction import redact_text, resolve_redaction_version, rule_ancestors, rule_delta
from .structuring import build_page_artifact, page_input_hash, sha256_hex


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


class DocumentService:
    def __init__(self, storage: StoragePort) -> None:
        self._storage = storage

    def register_document(self, document_id: str, pages: list[tuple[str, str]]) -> Document:
        """Register a document with stable page ids, in submission order."""
        if not pages:
            raise ValueError("a document needs at least one page")
        page_ids = [pid for pid, _ in pages]
        if len(set(page_ids)) != len(page_ids):
            raise ValueError("page ids must be unique within a document")
        model_pages = tuple(
            Page(page_id=pid, page_index=i, kind=PageKind(kind)) for i, (pid, kind) in enumerate(pages)
        )
        document = Document(document_id=document_id, pages=model_pages)
        self._storage.create_document(document)
        return document

    def get_document(self, document_id: str) -> Document:
        document = self._storage.get_document(document_id)
        if document is None:
            raise DocumentNotFound(document_id)
        return document


class RerunPlanner:
    """Computes the precise rerun set when redaction rules change.

    A page needs re-processing only if the rule delta between the version
    that produced its artifact and the target version touches a sensitive
    type actually present on the page (recorded as matched_types at
    extraction time). Unchanged pages are reused byte-identically.
    """

    DONE = "DONE"  # an artifact already exists for the target version
    REUSE = "REUSE"  # an ancestor artifact is provably unaffected by the delta
    RERUN = "RERUN"  # must re-extract/re-redact this page

    def __init__(self, storage: StoragePort) -> None:
        self._storage = storage

    def plan(self, document_id: str, target_version: str) -> list[PagePlan]:
        target_version = resolve_redaction_version(target_version)
        document = self._storage.get_document(document_id)
        if document is None:
            raise DocumentNotFound(document_id)
        ancestors = rule_ancestors(target_version)
        plans: list[PagePlan] = []
        for page in document.pages:
            existing = self._storage.get_page_artifact(document_id, page.page_id, target_version)
            if existing is not None:
                plans.append(PagePlan(page.page_id, self.DONE, target_version, existing))
                continue
            decision = PagePlan(page.page_id, self.RERUN, None, None)
            for ancestor in ancestors:
                candidate = self._storage.get_page_artifact(document_id, page.page_id, ancestor)
                if candidate is None:
                    continue
                added, removed = rule_delta(ancestor, target_version)
                matched = frozenset(candidate.matched_types)
                if not (matched & added) and not (matched & removed):
                    decision = PagePlan(page.page_id, self.REUSE, ancestor, candidate)
                break  # nearest ancestor with an artifact decides
            plans.append(decision)
        return plans


@dataclass(frozen=True)
class PagePlan:
    page_id: str
    action: str  # RerunPlanner.DONE | REUSE | RERUN
    from_version: str | None
    artifact: PageArtifact | None  # the artifact to reuse (REUSE) or skip (DONE)


@dataclass(frozen=True)
class JobView:
    """Read model returned by job queries."""

    job: Job
    pages_total: int
    pages_completed: int
    pending_alt_text: tuple[str, ...]
    manifest_hash: str | None


class JobService:
    def __init__(self, storage: StoragePort, clock: ClockPort) -> None:
        self._storage = storage
        self._clock = clock

    def submit(self, document_id: str, redaction_version: str | None = None) -> Job:
        document = self._storage.get_document(document_id)
        if document is None:
            raise DocumentNotFound(document_id)
        now = self._clock.now()
        job = Job(
            job_id=_new_id("job"),
            document_id=document.document_id,
            status=JobStatus.QUEUED,
            redaction_version=resolve_redaction_version(redaction_version),
            attempts=0,
            worker_id=None,
            lease_expires_at=None,
            error=None,
            created_at=now,
            updated_at=now,
        )
        self._storage.create_job(job)
        return job

    def get_view(self, job_id: str) -> JobView:
        job = self._storage.get_job(job_id)
        if job is None:
            raise JobNotFound(job_id)
        document = self._storage.get_document(job.document_id)
        pages_total = len(document.pages) if document else 0
        artifacts = self._storage.list_page_artifacts(job.document_id, version=job.redaction_version)
        pending_alt = tuple(a.page_id for a in artifacts if a.requires_alt_text)
        manifest = self._storage.get_manifest(
            job.document_id, version=manifest_version_for(job.redaction_version)
        )
        return JobView(
            job=job,
            pages_total=pages_total,
            pages_completed=len(artifacts),
            pending_alt_text=pending_alt,
            manifest_hash=manifest.manifest_hash if manifest else None,
        )

    def cancel(self, job_id: str) -> Job:
        job = self._storage.get_job(job_id)
        if job is None:
            raise JobNotFound(job_id)
        if job.status in TERMINAL_STATUSES:
            raise InvalidJobState(f"cannot cancel a job in state {job.status}")
        cancelled = self._storage.cancel_job(job_id, self._clock.now())
        if cancelled is None:  # lost a race with completion
            raise InvalidJobState("job reached a terminal state before cancellation landed")
        return cancelled

    def retry(self, job_id: str) -> Job:
        job = self._storage.get_job(job_id)
        if job is None:
            raise JobNotFound(job_id)
        if job.status is not JobStatus.FAILED:
            raise InvalidJobState(f"only FAILED jobs can be retried, got {job.status}")
        requeued = self._storage.requeue_job(job_id, self._clock.now())
        if requeued is None:
            raise InvalidJobState("job state changed before retry landed")
        return requeued

    def list_attempts(self, job_id: str) -> list[PageAttempt]:
        """Audit ledger of page attempts for one job."""
        job = self._storage.get_job(job_id)
        if job is None:
            raise JobNotFound(job_id)
        return self._storage.list_page_attempts(job.document_id, job_id=job.job_id)

    def rerun_plan(self, document_id: str, target_version: str) -> list[PagePlan]:
        """The precise rerun set for converting a document to a rules version."""
        return RerunPlanner(self._storage).plan(document_id, target_version)


class Worker:
    """Claims leased jobs and converts documents page by page.

    Every step is idempotent, so a crashed or preempted worker can be
    replaced by another one without duplicating artifacts or manifests.
    """

    def __init__(
        self,
        storage: StoragePort,
        converter: ConverterPort,
        ocr: OcrPort,
        clock: ClockPort,
        worker_id: str,
        lease_seconds: float = 30.0,
        renew_before_seconds: float = 10.0,
        hooks: WorkerHooks | None = None,
    ) -> None:
        self._storage = storage
        self._converter = converter
        self._ocr = ocr
        self._clock = clock
        self.worker_id = worker_id
        self._lease_seconds = lease_seconds
        self._renew_before = renew_before_seconds
        self._hooks = hooks or NoopWorkerHooks()

    def run_until_idle(self) -> int:
        """Process claimable jobs until none remain. Returns jobs handled."""
        handled = 0
        while self.run_once():
            handled += 1
        return handled

    def run_once(self) -> bool:
        """Claim and process one job. Returns False when nothing was claimable."""
        job = self._storage.claim_next_job(self.worker_id, self._clock.now(), self._lease_seconds)
        if job is None:
            return False
        try:
            self._process(job)
        except (JobCancelled, LeaseLost):
            pass  # someone else owns the outcome now
        return True

    # -- internals ---------------------------------------------------------

    def _process(self, job: Job) -> None:
        document = self._storage.get_document(job.document_id)
        if document is None:
            self._fail(job, f"document {job.document_id} disappeared")
            return
        # compute the precise rerun set before touching any page
        plans = {
            plan.page_id: plan
            for plan in RerunPlanner(self._storage).plan(document.document_id, job.redaction_version)
        }
        try:
            for page in document.pages:
                self._check_cancelled(job)
                self._maybe_renew_lease(job)
                self._hooks.before_page(job, page)
                plan = plans[page.page_id]
                if plan.action is RerunPlanner.DONE:
                    self._hooks.after_page_saved(job, plan.artifact)
                elif plan.action is RerunPlanner.REUSE:
                    adopted = self._storage.adopt_page_artifact(plan.artifact, job.redaction_version)
                    self._hooks.after_page_saved(job, adopted)
                else:
                    try:
                        self._process_page(job, page)
                    except (OcrTimeoutError, ConversionError) as exc:
                        raise type(exc)(f"page {page.page_id}: {exc}") from exc
            self._check_cancelled(job)
            self._maybe_renew_lease(job)  # hold a valid lease into the publish
            self._hooks.before_publish(job)
            self._publish(job, document)
        except (JobCancelled, LeaseLost):
            raise
        except (OcrTimeoutError, ConversionError) as exc:
            self._fail(job, str(exc))

    def _process_page(self, job: Job, page: Page) -> PageArtifact:
        # a page that already has an artifact for this version is never
        # regenerated, whichever worker sees it
        existing = self._storage.get_page_artifact(job.document_id, page.page_id, job.redaction_version)
        if existing is not None:
            self._hooks.after_page_saved(job, existing)
            return existing

        input_hash = page_input_hash(
            job.job_id, job.attempts, job.document_id, page, job.redaction_version
        )
        attempt = self._storage.begin_page_attempt(
            PageAttempt(
                attempt_id=_new_id("att"),
                job_id=job.job_id,
                document_id=job.document_id,
                page_id=page.page_id,
                worker_id=self.worker_id,
                ordinal=0,  # assigned by storage
                job_run_epoch=job.attempts,
                input_hash=input_hash,
                status=AttemptStatus.STARTED,
                error=None,
                started_at=self._clock.now(),
                finished_at=None,
            ),
            self._clock.now(),
        )
        if attempt is None:
            raise LeaseLost(job.job_id)
        self._hooks.after_attempt_started(job, attempt)

        try:
            converted = self._converter.convert_page(job.document_id, page)
            if page.kind is PageKind.SCAN:
                raw_text = self._ocr.recognize(converted.image_ref or page.page_id)
            else:
                raw_text = converted.text or ""
            redacted = redact_text(raw_text, job.redaction_version)
            artifact = build_page_artifact(
                job.document_id, page, redacted,
                raw_text=raw_text, redaction_version=job.redaction_version,
            )
        except (OcrTimeoutError, ConversionError) as exc:
            # fenced too: a zombie worker cannot poison the ledger
            self._storage.fail_page_attempt(
                attempt.attempt_id, self.worker_id, input_hash, str(exc), self._clock.now()
            )
            raise

        outcome = self._storage.complete_page_attempt(
            attempt.attempt_id, self.worker_id, input_hash, artifact, self._clock.now()
        )
        if outcome.status == "REJECTED":
            raise LeaseLost(f"{job.job_id}: attempt {attempt.attempt_id} rejected ({outcome.reason})")
        stored = outcome.artifact or artifact
        self._hooks.after_page_saved(job, stored)
        return stored

    def _publish(self, job: Job, document: Document) -> None:
        artifacts = self._storage.list_page_artifacts(
            document.document_id, version=job.redaction_version
        )
        by_page = {a.page_id: a for a in artifacts}
        if set(by_page) != {p.page_id for p in document.pages}:
            raise RuntimeError("all pages must have artifacts before publishing")
        ordered = [by_page[p.page_id] for p in document.pages]

        outline = tuple(
            {"blockId": b.block_id, "pageId": a.page_id, "text": b.text, "level": b.level}
            for a in ordered
            for b in a.blocks
            if b.kind == "heading"
        )
        reading_order = tuple(b.block_id for a in ordered for b in a.blocks)
        pending_alt = tuple(a.page_id for a in ordered if a.requires_alt_text)
        manifest_version = manifest_version_for(job.redaction_version)
        content = {
            "manifestVersion": manifest_version,
            "documentId": document.document_id,
            "redactionVersion": job.redaction_version,
            "pages": [
                {"pageId": a.page_id, "pageIndex": a.page_index, "contentHash": a.content_hash}
                for a in ordered
            ],
            "outline": list(outline),
            "readingOrder": list(reading_order),
            "pendingAltText": list(pending_alt),
        }
        manifest = Manifest(
            manifest_id=_new_id("mfst"),
            document_id=document.document_id,
            manifest_version=manifest_version,
            redaction_version=job.redaction_version,
            page_entries=content["pages"],
            outline=outline,
            reading_order=reading_order,
            pending_alt_text=pending_alt,
            manifest_hash=sha256_hex(content),
            published_at=self._clock.now(),
        )
        outcome = self._storage.publish_manifest(job.job_id, self.worker_id, manifest)
        if outcome.status == "CANCELLED":
            raise JobCancelled(job.job_id)
        if outcome.status == "LEASE_LOST":
            raise LeaseLost(job.job_id)

    def _check_cancelled(self, job: Job) -> None:
        current = self._storage.get_job(job.job_id)
        if current is None or current.status is JobStatus.CANCELLED:
            raise JobCancelled(job.job_id)

    def _maybe_renew_lease(self, job: Job) -> None:
        """Renew when the remaining lease drops below the renew-before window.

        Always verifies ownership first: if the lease expired and another
        worker took over, this worker learns it here and stops."""
        current = self._storage.get_job(job.job_id)
        if (
            current is None
            or current.status is not JobStatus.RUNNING
            or current.worker_id != self.worker_id
        ):
            raise LeaseLost(job.job_id)
        remaining = (current.lease_expires_at or 0.0) - self._clock.now()
        if remaining < self._renew_before:
            if not self._renew_lease(job):
                raise LeaseLost(job.job_id)

    def _renew_lease(self, job: Job) -> bool:
        return self._storage.renew_lease(
            job.job_id, self.worker_id, self._clock.now() + self._lease_seconds
        )

    def _fail(self, job: Job, error: str) -> None:
        self._storage.mark_job_failed(job.job_id, self.worker_id, error, self._clock.now())
