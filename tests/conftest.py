from __future__ import annotations

import threading
import time
from typing import Any

import pytest

from app.api.container import build_container
from app.application.worker import LeaseConfig, Worker
from app.infrastructure.fakes import FakeConverter, FakeOcr


@pytest.fixture
def catalog() -> dict[str, Any]:
    from app.application.jobs import load_catalog

    return load_catalog()


@pytest.fixture
def container():
    return build_container(db_path=":memory:")


def run_to_completion(
    container,
    document_id: str = "DOC-11",
    worker_id: str = "w1",
    redaction_version: str | None = None,
) -> dict:
    container.jobs.submit_job(document_id, redaction_version=redaction_version)
    jobs = container.repo.list_unfinished_jobs()
    job_id = jobs[0]["job_id"]
    worker = container.build_worker(worker_id)
    result = worker.run_job(job_id)
    assert result == "COMPLETED", f"expected COMPLETED, got {result}"
    detail = container.jobs.get_job_detail(job_id)
    assert detail is not None
    return detail


def comparable_manifest(detail: dict) -> dict:
    m = detail["manifest"]
    assert m is not None
    return {
        "manifestVersion": m.get("manifest_version", "artifact.v1"),
        "documentId": m["document_id"],
        "redactionVersion": m["redaction_version"],
        "documentTitle": m["document_title"],
        "pages": [
            {
                "pageId": p["pageId"],
                "order": p["order"],
                "title": p["title"],
                "artifactHash": p["artifactHash"],
                "missingAltText": p["missingAltText"],
            }
            for p in sorted(m["pages"], key=lambda p: p["order"])
        ],
    }


def build_fresh():
    return build_container(db_path=":memory:")


def artifact_hashes(detail: dict) -> dict[str, str]:
    return {p["pageId"]: p["artifactHash"] for p in detail["manifest"]["pages"]}


LONG_LEASE = LeaseConfig(duration_seconds=3600, renew_before_seconds=1)
