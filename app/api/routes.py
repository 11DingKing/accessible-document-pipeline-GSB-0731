"""HTTP routes. All behavior lives in the domain services behind ports."""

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
    return JobResponse(
        jobId=view.job.job_id,
        documentId=view.job.document_id,
        status=str(view.job.status),
        redactionVersion=view.job.redaction_version,
        attempts=view.job.attempts,
        workerId=view.job.worker_id,
        leaseExpiresAt=view.job.lease_expires_at,
        pagesTotal=view.pages_total,
        pagesCompleted=view.pages_completed,
        pendingAltText=list(view.pending_alt_text),
        error=view.job.error,
        manifestHash=view.manifest_hash,
    )


@router.post("/documents", response_model=DocumentResponse, status_code=status.HTTP_201_CREATED)
def create_document(body: CreateDocumentRequest, request: Request) -> DocumentResponse:
    service = _container(request).documents
    try:
        document = service.register_document(
            body.documentId, [(p.pageId, p.kind) for p in body.pages]
        )
    except DuplicateDocument as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
    return DocumentResponse(
        documentId=document.document_id,
        pages=[{"pageId": p.page_id, "pageIndex": p.page_index, "kind": str(p.kind)} for p in document.pages],
    )


@router.get("/documents/{document_id}", response_model=DocumentResponse)
def get_document(document_id: str, request: Request) -> DocumentResponse:
    try:
        document = _container(request).documents.get_document(document_id)
    except DocumentNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
    return DocumentResponse(
        documentId=document.document_id,
        pages=[{"pageId": p.page_id, "pageIndex": p.page_index, "kind": str(p.kind)} for p in document.pages],
    )


@router.post("/jobs", response_model=JobResponse, status_code=status.HTTP_202_ACCEPTED)
def submit_job(body: CreateJobRequest, request: Request) -> JobResponse:
    service = _container(request).jobs
    try:
        job = service.submit(body.documentId, body.redactionVersion)
    except DocumentNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
    except UnknownRedactionVersion as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
    return _job_response(service.get_view(job.job_id))


@router.get("/jobs/{job_id}", response_model=JobResponse)
def get_job(job_id: str, request: Request) -> JobResponse:
    try:
        return _job_response(_container(request).jobs.get_view(job_id))
    except JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc


@router.post("/jobs/{job_id}/cancel", response_model=JobResponse)
def cancel_job(job_id: str, request: Request) -> JobResponse:
    service = _container(request).jobs
    try:
        service.cancel(job_id)
    except JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
    except InvalidJobState as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    return _job_response(service.get_view(job_id))


@router.post("/jobs/{job_id}/retry", response_model=JobResponse)
def retry_job(job_id: str, request: Request) -> JobResponse:
    service = _container(request).jobs
    try:
        service.retry(job_id)
    except JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
    except InvalidJobState as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    return _job_response(service.get_view(job_id))


@router.get("/jobs/{job_id}/attempts", response_model=list[AttemptResponse])
def list_attempts(job_id: str, request: Request) -> list[AttemptResponse]:
    service = _container(request).jobs
    try:
        attempts = service.list_attempts(job_id)
    except JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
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
def rerun_plan(document_id: str, request: Request, redactionVersion: str = "R2") -> RerunPlanResponse:
    service = _container(request).jobs
    try:
        plans = service.rerun_plan(document_id, redactionVersion)
    except DocumentNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
    except UnknownRedactionVersion as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
    return RerunPlanResponse(
        documentId=document_id,
        targetVersion=redactionVersion,
        manifestVersion=manifest_version_for(redactionVersion),
        pages=[
            RerunPlanEntry(pageId=p.page_id, action=p.action, fromVersion=p.from_version)
            for p in plans
        ],
    )


@router.get("/documents/{document_id}/manifest", response_model=ManifestResponse)
def get_manifest(document_id: str, request: Request, version: str | None = None) -> ManifestResponse:
    manifest = _container(request).storage.get_manifest(document_id, version=version)
    if manifest is None:
        suffix = f" ({version})" if version else ""
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"no manifest for {document_id}{suffix}")
    return ManifestResponse(
        manifestId=manifest.manifest_id,
        documentId=manifest.document_id,
        manifestVersion=manifest.manifest_version,
        redactionVersion=manifest.redaction_version,
        manifestHash=manifest.manifest_hash,
        pages=list(manifest.page_entries),
        outline=list(manifest.outline),
        readingOrder=list(manifest.reading_order),
        pendingAltText=list(manifest.pending_alt_text),
        publishedAt=manifest.published_at,
    )
