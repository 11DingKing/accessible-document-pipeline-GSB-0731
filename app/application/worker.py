from __future__ import annotations

import logging
import threading
import uuid
from dataclasses import dataclass
from typing import Callable

from app.domain.enums import JobStatus, PageStatus
from app.domain.exceptions import (
    AttemptSupersededError,
    LeaseLostError,
    OcrFailedError,
    StaleInputError,
)
from app.domain.ports import ClockPort, JobRepository
from app.domain.services import (
    DocumentProcessor,
    ManifestPublisher,
    ProcessingContext,
)

log = logging.getLogger(__name__)


@dataclass
class LeaseConfig:
    duration_seconds: float = 30.0
    renew_before_seconds: float = 10.0


class Worker:
    def __init__(
        self,
        repo: JobRepository,
        processor: DocumentProcessor,
        publisher: ManifestPublisher,
        clock: ClockPort,
        worker_id: str | None = None,
        lease_config: LeaseConfig | None = None,
        sleep_fn: Callable[[float], None] | None = None,
        disable_renewal: bool = False,
        upgrade_service=None,
    ) -> None:
        self.repo = repo
        self.processor = processor
        self.publisher = publisher
        self.clock = clock
        self.worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self.lease_config = lease_config or LeaseConfig()
        self._sleep = sleep_fn or self._default_sleep
        self._stop = threading.Event()
        self._disable_renewal = disable_renewal
        self.upgrade_service = upgrade_service

    @staticmethod
    def _default_sleep(seconds: float) -> None:
        import time

        time.sleep(seconds)

    def stop(self) -> None:
        self._stop.set()

    def reset_stop(self) -> None:
        self._stop.clear()

    def _lease_expiry(self) -> str:
        from datetime import datetime, timedelta, timezone

        now = datetime.fromisoformat(self.clock.now_iso())
        return (now + timedelta(seconds=self.lease_config.duration_seconds)).isoformat()

    def run_job(self, job_id: str) -> str:
        job = self.repo.get_job(job_id)
        if job is None:
            return "NOT_FOUND"
        if job["status"] == JobStatus.COMPLETED.value:
            return "COMPLETED"
        if job["cancel_requested"]:
            return "CANCELLED"

        if job["status"] != JobStatus.PROCESSING.value:
            self.repo.update_job_status(
                job_id, JobStatus.PROCESSING.value, self.clock.now_iso()
            )

        self._recover_upgrade(job_id)

        while not self._stop.is_set():
            job = self.repo.get_job(job_id)
            if job is None:
                return "NOT_FOUND"
            if job["cancel_requested"]:
                self._finalize_cancel(job_id)
                return "CANCELLED"

            page = self.repo.claim_next_page(
                job_id,
                self.worker_id,
                self.clock.now_iso(),
                self._lease_expiry(),
            )
            if page is None:
                if self._all_done(job_id):
                    return self._try_finalize(job_id, job)
                return "IDLE"

            self._process_with_lease(job_id, job, page)

        return "STOPPED"

    def _recover_upgrade(self, job_id: str) -> None:
        if self.upgrade_service is None:
            return
        job = self.repo.get_job(job_id)
        if job is None or not job.get("target_redaction_version"):
            return
        target = job["target_redaction_version"]
        pages = self.repo.list_pages(job_id)
        for page in pages:
            if page["status"] != PageStatus.COMPLETED.value:
                continue
            if self.repo.get_artifact(page["page_id"], target) is not None:
                continue
            prior = self.repo.list_artifacts(job_id)
            source = next(
                (
                    a
                    for a in prior
                    if a["page_id"] == page["page_id"]
                    and a["redaction_version"] != target
                ),
                None,
            )
            if source is None:
                continue
            ctx = ProcessingContext(
                job_id=job_id,
                document_id=job["document_id"],
                redaction_version=target,
                worker_id=self.worker_id,
            )
            self.processor.materialize_rebuilt_artifact(ctx, page, source)
            log.info(
                "recovery materialized %s@%s for page %s",
                target,
                target,
                page["page_id"],
            )

    def process_one_page(self, job_id: str) -> bool:
        job = self.repo.get_job(job_id)
        if job is None:
            return False
        if job["cancel_requested"]:
            self._finalize_cancel(job_id)
            return False
        if job["status"] == JobStatus.COMPLETED.value:
            return False
        if job["status"] != JobStatus.PROCESSING.value:
            self.repo.update_job_status(
                job_id, JobStatus.PROCESSING.value, self.clock.now_iso()
            )
        page = self.repo.claim_next_page(
            job_id, self.worker_id, self.clock.now_iso(), self._lease_expiry()
        )
        if page is None:
            return False
        self._process_with_lease(job_id, job, page)
        return True

    def _process_with_lease(self, job_id: str, job: dict, page: dict) -> None:
        stop_renewer = threading.Event()
        lease_lost = threading.Event()

        def renew_loop() -> None:
            interval = max(
                0.1,
                self.lease_config.duration_seconds
                - self.lease_config.renew_before_seconds,
            )
            while not stop_renewer.wait(interval):
                if self._disable_renewal:
                    continue
                ok = self.repo.renew_page_lease(
                    job_id, page["page_id"], self.worker_id, self._lease_expiry()
                )
                if not ok:
                    lease_lost.set()
                    return

        renewer = threading.Thread(
            target=renew_loop, name=f"renew-{page['page_id']}", daemon=True
        )
        renewer.start()
        target_version = (
            job.get("target_redaction_version") or job["redaction_version"]
        )
        ctx = ProcessingContext(
            job_id=job_id,
            document_id=job["document_id"],
            redaction_version=target_version,
            worker_id=self.worker_id,
            lease_lost=lease_lost,
        )
        try:
            self.processor.process_page(ctx, page)
            log.info("worker %s completed page %s", self.worker_id, page["page_id"])
        except (LeaseLostError, AttemptSupersededError, StaleInputError) as exc:
            log.warning(
                "worker %s lost page %s (%s); another worker may take over",
                self.worker_id,
                page["page_id"],
                type(exc).__name__,
            )
        except OcrFailedError as exc:
            log.error("page %s failed permanently: %s", page["page_id"], exc)
            self.repo.update_page(
                job_id,
                page["page_id"],
                {
                    "status": PageStatus.FAILED.value,
                    "error": str(exc),
                    "lease_owner": None,
                    "lease_expires_at": None,
                    "updated_at": self.clock.now_iso(),
                },
                expect_owner=self.worker_id,
            )
        except Exception as exc:
            log.exception("unexpected error on page %s", page["page_id"])
            self.repo.update_page(
                job_id,
                page["page_id"],
                {
                    "status": PageStatus.PENDING.value,
                    "error": f"unexpected error: {type(exc).__name__}",
                    "lease_owner": None,
                    "lease_expires_at": None,
                    "updated_at": self.clock.now_iso(),
                },
                expect_owner=self.worker_id,
            )
            raise
        finally:
            stop_renewer.set()
            renewer.join(timeout=2.0)

        self._try_finalize(job_id, job)

    def _all_done(self, job_id: str) -> bool:
        counts = self.repo.count_pages_by_status(job_id)
        return not (
            counts.get("PENDING", 0)
            or counts.get("PROCESSING", 0)
        )

    def _try_finalize(self, job_id: str, job: dict) -> str:
        fresh = self.repo.get_job(job_id)
        if fresh is not None:
            job = fresh
        if job["cancel_requested"]:
            self._finalize_cancel(job_id)
            return "CANCELLED"
        counts = self.repo.count_pages_by_status(job_id)
        if counts.get("FAILED", 0):
            self.repo.update_job_status(
                job_id, JobStatus.FAILED.value, self.clock.now_iso()
            )
            return "FAILED"
        if counts.get("PENDING", 0) or counts.get("PROCESSING", 0):
            return "PROCESSING"
        target_version = (
            job.get("target_redaction_version") or job["redaction_version"]
        )
        ctx = ProcessingContext(
            job_id=job_id,
            document_id=job["document_id"],
            redaction_version=target_version,
            worker_id=self.worker_id,
        )
        published = self.publisher.try_publish(ctx)
        if published:
            return "COMPLETED"
        existing = self.repo.get_manifest(job_id, target_version)
        if existing is not None:
            return "COMPLETED"
        return "PROCESSING"

    def _finalize_cancel(self, job_id: str) -> None:
        pages = self.repo.list_pages(job_id)
        for p in pages:
            if p["status"] == PageStatus.PENDING.value:
                self.repo.update_page(
                    job_id,
                    p["page_id"],
                    {
                        "status": PageStatus.FAILED.value,
                        "error": "cancelled",
                        "updated_at": self.clock.now_iso(),
                    },
                )
        self.repo.update_job_status(
            job_id,
            JobStatus.CANCELLED.value,
            self.clock.now_iso(),
            cancel_requested=True,
        )
