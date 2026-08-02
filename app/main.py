from __future__ import annotations

import logging
import os
from pathlib import Path

from fastapi import FastAPI

from app.api.container import build_container
from app.api.routes import WorkerManager, router

logging.basicConfig(level=logging.INFO)


def create_app(db_path: str | None = None, start_worker: bool = True) -> FastAPI:
    app = FastAPI(title="Accessible Document Pipeline", version="1.0.0")
    if db_path is None:
        data_dir = Path(os.environ.get("ADP_DATA_DIR", ".data"))
        data_dir.mkdir(parents=True, exist_ok=True)
        db_path = str(data_dir / "pipeline.db")
    container = build_container(db_path=db_path)
    app.state.container = container
    app.include_router(router)

    manager = WorkerManager(container)
    app.state.worker_manager = manager
    if start_worker:
        manager.start()

    @app.on_event("shutdown")
    def _shutdown() -> None:
        manager.stop()

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    return app


app = create_app()
