"""FastAPI routes. This is the only layer that speaks HTTP; it delegates all
behavior to the domain services resolved from the app container."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request, status

from app.domain.exceptions import (
    DocumentNotFound,
    DuplicateDocument,
    InvalidJobState,
    JobNotFound,
    UnknownRedactionVersion,
)
from app.domain.models import manifest_version_for
from app.domain.services import JobView

from .schemas import (
    AttemptResponse,
    CreateDocumentRequest,
    CreateJobRequest,
    DocumentResponse,
    JobResponse,
    ManifestResponse,
    RerunPlanEntry,
    RerunPlanResponse,
)

router = APIRouter()


def _container(request: Request):
    return request.app.state.container


def _job_response(view: JobView) -> JobResponse:
    job = view.job
    return JobResponse(
        jobId=job.job_id,
        documentId=job.document_id,
        status=str(job.status),
        redactionVersion=job.redaction_version,
        attempts=job.attempts,
        workerId=job.worker_id,
        leaseExpiresAt=job.lease_expires_at,
        pagesTotal=view.pages_total,
        pagesCompleted=view.pages_completed,
        pendingAltText=list(view.pending_alt_text),
        error=job.error,
        manifestHash=view.manifest_hash,
    )


@router.post("/documents", status_code=status.HTTP_201_CREATED, response_model=DocumentResponse)
def create_document(request: Request, body: CreateDocumentRequest) -> DocumentResponse:
    container = _container(request)
    try:
        document = container.documents.register_document(
            body.documentId, [(p.pageId, p.kind) for p in body.pages]
        )
    except DuplicateDocument as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc))
    except ValueError as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc))
    return DocumentResponse(
        documentId=document.document_id,
        pages=[{"pageId": p.page_id, "kind": str(p.kind)} for p in document.pages],
    )


@router.get("/documents/{document_id}", response_model=DocumentResponse)
def get_document(request: Request, document_id: str) -> DocumentResponse:
    container = _container(request)
    try:
        document = container.documents.get_document(document_id)
    except DocumentNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc))
    return DocumentResponse(
        documentId=document.document_id,
        pages=[{"pageId": p.page_id, "kind": str(p.kind)} for p in document.pages],
    )


@router.post("/jobs", status_code=status.HTTP_202_ACCEPTED, response_model=JobResponse)
def submit_job(request: Request, body: CreateJobRequest) -> JobResponse:
    container = _container(request)
    try:
        job = container.jobs.submit(body.documentId, body.redactionVersion)
    except DocumentNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc))
    except UnknownRedactionVersion as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc))
    return _job_response(container.jobs.get_view(job.job_id))


@router.get("/jobs/{job_id}", response_model=JobResponse)
def get_job(request: Request, job_id: str) -> JobResponse:
    container = _container(request)
    try:
        return _job_response(container.jobs.get_view(job_id))
    except JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc))


@router.post("/jobs/{job_id}/cancel", response_model=JobResponse)
def cancel_job(request: Request, job_id: str) -> JobResponse:
    container = _container(request)
    try:
        container.jobs.cancel(job_id)
    except JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc))
    except InvalidJobState as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc))
    return _job_response(container.jobs.get_view(job_id))


@router.post("/jobs/{job_id}/retry", response_model=JobResponse)
def retry_job(request: Request, job_id: str) -> JobResponse:
    container = _container(request)
    try:
        container.jobs.retry(job_id)
    except JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc))
    except InvalidJobState as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc))
    return _job_response(container.jobs.get_view(job_id))


@router.get("/jobs/{job_id}/attempts", response_model=list[AttemptResponse])
def list_attempts(request: Request, job_id: str) -> list[AttemptResponse]:
    container = _container(request)
    try:
        attempts = container.jobs.list_attempts(job_id)
    except JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc))
    return [
        AttemptResponse(
            attemptId=a.attempt_id,
            jobId=a.job_id,
            pageId=a.page_id,
            workerId=a.worker_id,
            ordinal=a.ordinal,
            jobRunEpoch=a.job_run_epoch,
            inputHash=a.input_hash,
            status=str(a.status),
            error=a.error,
            startedAt=a.started_at,
            finishedAt=a.finished_at,
        )
        for a in attempts
    ]


@router.get("/documents/{document_id}/rerun-plan", response_model=RerunPlanResponse)
def rerun_plan(request: Request, document_id: str, redactionVersion: str | None = None) -> RerunPlanResponse:
    container = _container(request)
    try:
        plans = container.jobs.rerun_plan(document_id, redactionVersion)
    except DocumentNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc))
    except UnknownRedactionVersion as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc))
    from app.domain.redaction import resolve_redaction_version

    version = resolve_redaction_version(redactionVersion)
    return RerunPlanResponse(
        documentId=document_id,
        redactionVersion=version,
        manifestVersion=manifest_version_for(version),
        pages=[
            RerunPlanEntry(pageId=p.page_id, action=p.action, fromVersion=p.from_version)
            for p in plans
        ],
    )


@router.get("/documents/{document_id}/manifest", response_model=ManifestResponse)
def get_manifest(request: Request, document_id: str, manifestVersion: str | None = None) -> ManifestResponse:
    container = _container(request)
    manifest = container.storage.get_manifest(document_id, manifestVersion)
    if manifest is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "manifest not found")
    return ManifestResponse(
        manifestId=manifest.manifest_id,
        documentId=manifest.document_id,
        manifestVersion=manifest.manifest_version,
        redactionVersion=manifest.redaction_version,
        manifestHash=manifest.manifest_hash,
        pageEntries=list(manifest.page_entries),
        outline=list(manifest.outline),
        readingOrder=list(manifest.reading_order),
        pendingAltText=list(manifest.pending_alt_text),
        publishedAt=manifest.published_at,
    )
