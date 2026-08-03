from __future__ import annotations

from pydantic import BaseModel, Field


class SubmitJobRequest(BaseModel):
    document_id: str = Field(..., alias="documentId")
    redaction_version: str | None = Field(None, alias="redactionVersion")


class PageResponse(BaseModel):
    page_id: str = Field(..., alias="pageId")
    kind: str
    order: int
    status: str
    attempt_count: int = Field(..., alias="attemptCount")
    artifact_hash: str | None = Field(None, alias="artifactHash")
    error: str | None = None


class JobResponse(BaseModel):
    job_id: str = Field(..., alias="jobId")
    document_id: str = Field(..., alias="documentId")
    status: str
    redaction_version: str = Field(..., alias="redactionVersion")
    cancel_requested: bool = Field(..., alias="cancelRequested")
    created_at: str = Field(..., alias="createdAt")
    updated_at: str = Field(..., alias="updatedAt")


class JobDetailResponse(JobResponse):
    pages: list[PageResponse]
    manifest: dict | None = None


class MessageResponse(BaseModel):
    message: str
