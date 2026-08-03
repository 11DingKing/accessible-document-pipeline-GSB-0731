from __future__ import annotations

import logging
import threading
import time

from fastapi import APIRouter, HTTPException, Request

from app.api.schemas import (
    JobDetailResponse,
    JobResponse,
    MessageResponse,
    SubmitJobRequest,
)

log = logging.getLogger(__name__)

router = APIRouter(prefix="/jobs", tags=["jobs"])


def _page_resp(p: dict) -> dict:
    return {
        "pageId": p["page_id"],
        "kind": p["kind"],
        "order": p["order_index"],
        "status": p["status"],
        "attemptCount": p["attempt_count"],
        "artifactHash": p.get("artifact_hash"),
        "error": p.get("error"),
    }


def _job_resp(job: dict) -> dict:
    return {
        "jobId": job["job_id"],
        "documentId": job["document_id"],
        "status": job["status"],
        "redactionVersion": job["redaction_version"],
        "cancelRequested": job["cancel_requested"],
        "createdAt": job["created_at"],
        "updatedAt": job["updated_at"],
    }


@router.post("", response_model=JobResponse, status_code=201)
def submit_job(req: SubmitJobRequest, request: Request) -> dict:
    container = request.app.state.container
    try:
        job = container.jobs.submit_job(
            req.document_id, redaction_version=req.redaction_version
        )
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except KeyError as exc:
        raise HTTPException(status_code=400, detail=f"unknown redaction version: {exc}")
    request.app.state.worker_manager.wake()
    return _job_resp(job)


@router.get("/{job_id}", response_model=JobDetailResponse)
def get_job(job_id: str, request: Request) -> dict:
    container = request.app.state.container
    detail = container.jobs.get_job_detail(job_id)
    if detail is None:
        raise HTTPException(status_code=404, detail="job not found")
    return {
        **_job_resp(detail["job"]),
        "pages": [_page_resp(p) for p in detail["pages"]],
        "manifest": detail["manifest"],
    }


@router.post("/{job_id}/cancel", response_model=JobResponse)
def cancel_job(job_id: str, request: Request) -> dict:
    container = request.app.state.container
    job = container.jobs.cancel_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return _job_resp(job)


@router.post("/{job_id}/retry", response_model=JobResponse)
def retry_job(job_id: str, request: Request) -> dict:
    container = request.app.state.container
    job = container.jobs.retry_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    request.app.state.worker_manager.wake()
    return _job_resp(job)


@router.post("/{job_id}/upgrade")
def upgrade_job(job_id: str, request: Request, payload: dict) -> dict:
    container = request.app.state.container
    target = payload.get("redactionVersion")
    if not target:
        raise HTTPException(status_code=400, detail="redactionVersion is required")
    try:
        plan = container.upgrade.upgrade(job_id, target)
    except Exception as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    request.app.state.worker_manager.wake()
    return {
        "jobId": plan.job_id,
        "documentId": plan.document_id,
        "fromVersion": plan.from_version,
        "toVersion": plan.to_version,
        "rerunPageIds": list(plan.rerun_page_ids),
        "reusedPageIds": list(plan.reused_page_ids),
    }


@router.get("/{job_id}/manifests/{redaction_version}")
def get_manifest_version(job_id: str, redaction_version: str, request: Request) -> dict:
    container = request.app.state.container
    manifest = container.repo.get_manifest(job_id, redaction_version)
    if manifest is None:
        raise HTTPException(status_code=404, detail="manifest not found")
    return manifest


@router.get("/{job_id}/manifests")
def list_manifest_versions(job_id: str, request: Request) -> list[dict]:
    container = request.app.state.container
    return container.repo.list_manifests(job_id)


@router.get("", response_model=list[JobResponse])
def list_jobs(request: Request) -> list[dict]:
    container = request.app.state.container
    out = []
    for j in container.repo.list_unfinished_jobs():
        out.append(_job_resp(j))
    return out


class WorkerManager:
    def __init__(self, container, poll_interval: float = 0.2) -> None:
        self.container = container
        self.poll_interval = poll_interval
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._wake.clear()
            self._thread = threading.Thread(
                target=self._run, name="job-worker", daemon=True
            )
            self._thread.start()

    def wake(self) -> None:
        self._wake.set()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()

    def _recover(self) -> None:
        worker = self.container.build_worker()
        for job in self.container.repo.list_unfinished_jobs():
            try:
                worker.run_job(job["job_id"])
            except Exception:
                log.exception("recovery run failed for %s", job["job_id"])

    def _run(self) -> None:
        self._recover()
        while not self._stop.is_set():
            worker = self.container.build_worker()
            for job in self.container.repo.list_unfinished_jobs():
                if self._stop.is_set():
                    return
                if job["cancel_requested"] and job["status"] == "QUEUED":
                    self.container.jobs.cancel_job(job["job_id"])
                    continue
                try:
                    worker.run_job(job["job_id"])
                except Exception:
                    log.exception("worker run failed for %s", job["job_id"])
            self._wake.wait(timeout=self.poll_interval)
            self._wake.clear()
