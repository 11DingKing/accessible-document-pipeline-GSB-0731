from __future__ import annotations

import json
import logging
from dataclasses import dataclass

from app.domain.enums import AttemptStatus, JobStatus
from app.domain.exceptions import DomainError
from app.domain.ports import ClockPort, JobRepository
from app.domain.redaction import RedactionService
from app.domain.services import ProcessingContext, DocumentProcessor

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class UpgradePlan:
    job_id: str
    document_id: str
    from_version: str
    to_version: str
    rerun_page_ids: tuple[str, ...]
    reused_page_ids: tuple[str, ...]


class RuleUpgradeService:
    def __init__(
        self,
        repo: JobRepository,
        processor: DocumentProcessor,
        redaction: RedactionService,
        clock: ClockPort,
    ) -> None:
        self.repo = repo
        self.processor = processor
        self.redaction = redaction
        self.clock = clock

    def plan_upgrade(self, job_id: str, to_version: str) -> UpgradePlan:
        job = self.repo.get_job(job_id)
        if job is None:
            raise DomainError(f"job {job_id} not found")
        from_version = job["redaction_version"]
        if from_version == to_version:
            raise DomainError(f"job {job_id} already at {to_version}")
        if not self.redaction.is_successor(from_version, to_version):
            raise DomainError(
                f"{to_version} is not a successor of {from_version}"
            )

        existing = self.repo.get_manifest(job_id, to_version)
        if existing is not None:
            return UpgradePlan(
                job_id=job_id,
                document_id=job["document_id"],
                from_version=from_version,
                to_version=to_version,
                rerun_page_ids=tuple(),
                reused_page_ids=tuple(),
            )

        old_artifacts = self.repo.list_artifacts(job_id, from_version)
        page_records = []
        for art in old_artifacts:
            page_records.append(
                {
                    "page_id": art["page_id"],
                    "matched_types": json.loads(art["matched_types_json"]),
                    "input_hash": art["input_hash"],
                    "current_input_hash": art["input_hash"],
                }
            )
        rerun = self.redaction.rerun_page_ids(
            from_version, to_version, page_records
        )
        rerun_set = set(rerun)
        reused = [
            art["page_id"] for art in old_artifacts if art["page_id"] not in rerun_set
        ]
        return UpgradePlan(
            job_id=job_id,
            document_id=job["document_id"],
            from_version=from_version,
            to_version=to_version,
            rerun_page_ids=tuple(rerun),
            reused_page_ids=tuple(reused),
        )

    def upgrade(self, job_id: str, to_version: str) -> UpgradePlan:
        plan = self.plan_upgrade(job_id, to_version)
        if not plan.rerun_page_ids and not plan.reused_page_ids:
            return plan
        if self.repo.get_manifest(job_id, to_version) is not None:
            return plan

        now = self.clock.now_iso()
        self.repo.begin_upgrade(
            job_id, to_version, list(plan.rerun_page_ids), now
        )

        ctx = ProcessingContext(
            job_id=job_id,
            document_id=plan.document_id,
            redaction_version=to_version,
            worker_id="upgrade-coordinator",
        )
        pages = {p["page_id"]: p for p in self.repo.list_pages(job_id)}
        for page_id in plan.reused_page_ids:
            old = self.repo.get_artifact(page_id, plan.from_version)
            if old is None:
                continue
            page = pages[page_id]
            self.processor.materialize_rebuilt_artifact(ctx, page, old)

        log.info(
            "upgrade %s -> %s for job %s: rerun=%s reused=%s",
            plan.from_version,
            plan.to_version,
            job_id,
            plan.rerun_page_ids,
            plan.reused_page_ids,
        )
        return plan
