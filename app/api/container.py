from __future__ import annotations

import uuid
from dataclasses import dataclass, field

from app.application.jobs import JobApplicationService, build_redaction_service, load_catalog
from app.application.upgrade import RuleUpgradeService
from app.application.worker import LeaseConfig, Worker
from app.domain.services import DocumentProcessor, ManifestPublisher
from app.infrastructure.clock import SystemClock
from app.infrastructure.db import Database
from app.infrastructure.fakes import FaultInjectingStorage, FakeConverter, FakeOcr
from app.infrastructure.repositories import SQLiteJobRepository
from app.infrastructure.storage import InMemoryStorage


class UuidGenerator:
    def new(self) -> str:
        return uuid.uuid4().hex[:12]


@dataclass
class Container:
    db: Database
    repo: SQLiteJobRepository
    storage: InMemoryStorage
    fault_storage: FaultInjectingStorage
    converter: FakeConverter
    ocr: FakeOcr
    clock: SystemClock
    id_gen: UuidGenerator
    redaction: object
    jobs: JobApplicationService
    processor: DocumentProcessor
    publisher: ManifestPublisher
    upgrade: RuleUpgradeService
    lease_config: LeaseConfig
    catalog: dict

    def build_worker(
        self,
        worker_id: str | None = None,
        *,
        disable_renewal: bool = False,
    ) -> Worker:
        return Worker(
            repo=self.repo,
            processor=self.processor,
            publisher=self.publisher,
            clock=self.clock,
            worker_id=worker_id,
            lease_config=self.lease_config,
            disable_renewal=disable_renewal,
            upgrade_service=self.upgrade,
        )


def build_container(db_path: str = ":memory:") -> Container:
    catalog = load_catalog()
    db = Database(db_path)
    repo = SQLiteJobRepository(db)
    storage = InMemoryStorage()
    fault_storage = FaultInjectingStorage(storage)
    converter = FakeConverter(catalog.get("textPages", {}))
    ocr = FakeOcr(catalog.get("fakeOcr", {}))
    clock = SystemClock()
    id_gen = UuidGenerator()
    redaction = build_redaction_service(catalog)
    processor = DocumentProcessor(converter, ocr, fault_storage, repo, redaction, clock)
    publisher = ManifestPublisher(fault_storage, repo, clock, redaction)
    upgrade = RuleUpgradeService(repo, processor, redaction, clock)
    jobs = JobApplicationService(repo, clock, id_gen, redaction, catalog)
    lease_cfg = LeaseConfig(
        duration_seconds=float(catalog["lease"]["durationSeconds"]),
        renew_before_seconds=float(catalog["lease"]["renewBeforeSeconds"]),
    )
    return Container(
        db=db,
        repo=repo,
        storage=storage,
        fault_storage=fault_storage,
        converter=converter,
        ocr=ocr,
        clock=clock,
        id_gen=id_gen,
        redaction=redaction,
        jobs=jobs,
        processor=processor,
        publisher=publisher,
        upgrade=upgrade,
        lease_config=lease_cfg,
        catalog=catalog,
    )
