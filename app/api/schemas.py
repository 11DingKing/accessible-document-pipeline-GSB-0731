"""HTTP request/response schemas (API layer only)."""

from __future__ import annotations

from pydantic import BaseModel, Field


class PageSpec(BaseModel):
    pageId: str
    kind: str = Field(pattern="^(TEXT|SCAN)$")


class CreateDocumentRequest(BaseModel):
    documentId: str
    pages: list[PageSpec]


class DocumentResponse(BaseModel):
    documentId: str
    pages: list[dict]


class CreateJobRequest(BaseModel):
    documentId: str
    redactionVersion: str | None = None


class JobResponse(BaseModel):
    jobId: str
    documentId: str
    status: str
    redactionVersion: str
    attempts: int
    workerId: str | None
    leaseExpiresAt: float | None
    pagesTotal: int
    pagesCompleted: int
    pendingAltText: list[str]
    error: str | None
    manifestHash: str | None


class AttemptResponse(BaseModel):
    attemptId: str
    jobId: str
    pageId: str
    workerId: str
    ordinal: int
    jobRunEpoch: int
    inputHash: str
    status: str
    error: str | None
    startedAt: float
    finishedAt: float | None


class RerunPlanEntry(BaseModel):
    pageId: str
    action: str  # DONE | REUSE | RERUN
    fromVersion: str | None


class RerunPlanResponse(BaseModel):
    documentId: str
    targetVersion: str
    manifestVersion: str
    pages: list[RerunPlanEntry]


class ManifestResponse(BaseModel):
    manifestId: str
    documentId: str
    manifestVersion: str
    redactionVersion: str
    manifestHash: str
    pages: list[dict]
    outline: list[dict]
    readingOrder: list[str]
    pendingAltText: list[str]
    publishedAt: float
