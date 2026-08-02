"""Application assembly: container, FastAPI factory, background worker.

Run with:  uvicorn app.main:app

The demo server wires SQLite storage plus the scripted fakes loaded from
``materials/document-jobs.json`` (no network, no system OCR binary), and
runs a background worker loop so jobs progress end to end.
"""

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
    db_path: str,
    materials_path: str | os.PathLike[str] | None = None,
    worker_id: str = "bg-worker",
    lease_seconds: float = 30.0,
) -> AppContainer:
    storage = SqliteStorage(db_path)
    clock = SystemClock()
    documents = DocumentService(storage)
    jobs = JobService(storage, clock)

    converter = FakeConverter()
    ocr = FakeOcr()
    renew_before_seconds = 10.0
    path = Path(materials_path) if materials_path else _DEFAULT_MATERIALS
    if path.is_file():
        data = json.loads(path.read_text(encoding="utf-8"))
        converter = FakeConverter(texts=data.get("fakeText", {}))
        ocr = FakeOcr.from_materials(data.get("fakeOcr", {}))
        for doc in data.get("documents", []):
            documents.register_document(
                doc["documentId"], [(p["pageId"], p["kind"]) for p in doc["pages"]]
            )
        lease = data.get("lease", {})
        lease_seconds = float(lease.get("durationSeconds", lease_seconds))
        renew_before_seconds = float(lease.get("renewBeforeSeconds", renew_before_seconds))

    worker = Worker(
        storage, converter, ocr, clock, worker_id,
        lease_seconds=lease_seconds, renew_before_seconds=renew_before_seconds,
    )
    return AppContainer(storage=storage, documents=documents, jobs=jobs, worker=worker)


async def _worker_loop(worker: Worker) -> None:
    while True:
        try:
            worked = await asyncio.to_thread(worker.run_once)
        except Exception:  # demo loop: a crashed iteration must not kill the app
            worked = False
        await asyncio.sleep(0.1 if worked else 0.5)


def create_app(container: AppContainer | None = None, *, start_worker: bool = True) -> FastAPI:
    if container is None:
        container = build_container(os.environ.get("PIPELINE_DB", "pipeline.db"))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        task = asyncio.create_task(_worker_loop(container.worker)) if start_worker else None
        yield
        if task is not None:
            task.cancel()

    app = FastAPI(title="Accessible Document Pipeline", lifespan=lifespan)
    app.state.container = container
    app.include_router(router)
    return app


app = create_app()
