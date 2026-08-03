from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from app.domain.enums import JobStatus, PageStatus
from app.domain.ports import ClockPort, IdGeneratorPort, JobRepository
from app.domain.redaction import RedactionRule, RedactionService


MATERIALS_PATH = Path(__file__).resolve().parent.parent.parent / "materials" / "document-jobs.json"


def load_catalog(path: Path | str | None = None) -> dict[str, Any]:
    p = Path(path) if path else MATERIALS_PATH
    with open(p, "r", encoding="utf-8") as f:
        return json.load(f)


def build_redaction_service(catalog: dict[str, Any]) -> RedactionService:
    rules = [
        RedactionRule(
            version=r["version"],
            types=tuple(r["types"]),
            succeeds=r.get("succeeds"),
        )
        for r in catalog.get("redactionRules", [])
    ]
    return RedactionService(rules)


class JobApplicationService:
    def __init__(
        self,
        repo: JobRepository,
        clock: ClockPort,
        id_gen: IdGeneratorPort,
        redaction: RedactionService,
        catalog: dict[str, Any],
    ) -> None:
        self.repo = repo
        self.clock = clock
        self.id_gen = id_gen
        self.redaction = redaction
        self._pages_by_doc = {
            d["documentId"]: d["pages"] for d in catalog.get("documents", [])
        }

    def submit_job(
        self, document_id: str, redaction_version: str | None = None
    ) -> dict[str, Any]:
        if document_id not in self._pages_by_doc:
            raise ValueError(f"unknown documentId: {document_id}")
        existing = self.repo.get_job_by_document(document_id)
        if existing is not None:
            if existing["status"] == JobStatus.COMPLETED.value:
                return existing
            if existing["status"] in (
                JobStatus.QUEUED.value,
                JobStatus.PROCESSING.value,
            ):
                return existing
        version = redaction_version or self.redaction.latest_version
        self.redaction.get_rule(version)
        now = self.clock.now_iso()
        job_id = f"JOB-{self.id_gen.new()}"
        job = {
            "job_id": job_id,
            "document_id": document_id,
            "status": JobStatus.QUEUED.value,
            "redaction_version": version,
            "cancel_requested": False,
            "created_at": now,
            "updated_at": now,
        }
        pages = []
        for idx, p in enumerate(self._pages_by_doc[document_id]):
            pages.append(
                {
                    "page_id": p["pageId"],
                    "document_id": document_id,
                    "kind": p["kind"],
                    "order_index": idx,
                    "status": PageStatus.PENDING.value,
                    "attempt_count": 0,
                    "lease_owner": None,
                    "lease_expires_at": None,
                    "artifact_hash": None,
                    "error": None,
                    "updated_at": now,
                }
            )
        self.repo.create_job(job)
        self.repo.create_pages(job_id, pages)
        return self.repo.get_job(job_id)  # type: ignore[return-value]

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        return self.repo.get_job(job_id)

    def get_job_detail(self, job_id: str) -> dict[str, Any] | None:
        job = self.repo.get_job(job_id)
        if job is None:
            return None
        pages = self.repo.list_pages(job_id)
        manifest = self.repo.get_manifest(job_id)
        return {"job": job, "pages": pages, "manifest": manifest}

    def cancel_job(self, job_id: str) -> dict[str, Any] | None:
        now = self.clock.now_iso()
        requested = self.repo.request_cancel(job_id, now)
        job = self.repo.get_job(job_id)
        if job is None:
            return None
        if requested and job["status"] in (JobStatus.QUEUED.value,):
            self.repo.update_job_status(
                job_id, JobStatus.CANCELLED.value, now, cancel_requested=True
            )
        elif requested and job["status"] == JobStatus.PROCESSING.value:
            self.repo.update_job_status(
                job_id, JobStatus.PROCESSING.value, now, cancel_requested=True
            )
        return self.repo.get_job(job_id)

    def retry_job(self, job_id: str) -> dict[str, Any] | None:
        job = self.repo.get_job(job_id)
        if job is None:
            return None
        if job["status"] == JobStatus.COMPLETED.value:
            return job
        now = self.clock.now_iso()
        self.repo.requeue_failed_pages(job_id, now)
        pending = self.repo.count_pages_by_status(job_id).get("PENDING", 0)
        if pending > 0:
            self.repo.update_job_status(
                job_id, JobStatus.QUEUED.value, now, cancel_requested=False
            )
        return self.repo.get_job(job_id)
