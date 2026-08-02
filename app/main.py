"""Composition root: wire adapters into services and expose the FastAPI app."""
from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from fastapi import FastAPI

from app.adapters.clock import SystemClock
from app.adapters.fakes import FakeConverter, FakeOcr
from app.adapters.sqlite_storage import SqliteStorage
from app.api.routes import router
from app.domain.services import DocumentService, JobService, Worker

_DEFAULT_MATERIALS = Path(__file__).resolve().parent.parent / "materials" / "document-jobs.json"


@dataclass
class AppContainer:
    storage: SqliteStorage
    documents: DocumentService
    jobs: JobService
    worker: Worker


def build_container(
    db_path: str = ":memory:",
    materials_path: Path | None = None,
    lease_seconds: float = 30.0,
    renew_before_seconds: float = 10.0,
) -> AppContainer:
    storage = SqliteStorage(db_path)
    clock = SystemClock()
    documents = DocumentService(storage)
    jobs = JobService(storage, clock)

    materials_path = materials_path or _DEFAULT_MATERIALS
    texts: dict[str, str] = {}
    fake_ocr: dict = {}
    if Path(materials_path).is_file():
        materials = json.loads(Path(materials_path).read_text(encoding="utf-8"))
        fake_ocr = materials.get("fakeOcr", {})
        # Seed the documents described in the materials so the service is usable
        # out of the box for the demo/acceptance run.
        for document in materials.get("documents", []):
            documents.register_document(
                document["documentId"],
                [(p["pageId"], p["kind"]) for p in document["pages"]],
            )

    converter = FakeConverter(texts=texts)
    ocr = FakeOcr.from_materials(fake_ocr)
    worker = Worker(
        storage,
        converter,
        ocr,
        clock,
        lease_seconds=float(lease_seconds),
        renew_before_seconds=float(renew_before_seconds),
    )
    return AppContainer(storage=storage, documents=documents, jobs=jobs, worker=worker)


async def _worker_loop(worker: Worker) -> None:
    while True:
        try:
            worked = await asyncio.to_thread(worker.run_once)
        except Exception:
            worked = False
        if not worked:
            await asyncio.sleep(0.1)


def create_app(container: AppContainer | None = None) -> FastAPI:
    container = container or build_container(
        db_path=os.environ.get("PIPELINE_DB", ":memory:")
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        task = asyncio.create_task(_worker_loop(app.state.container.worker))
        try:
            yield
        finally:
            task.cancel()

    app = FastAPI(title="Accessible Document Pipeline", lifespan=lifespan)
    app.state.container = container
    app.include_router(router)
    return app


app = create_app()
