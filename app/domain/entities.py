from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

from .enums import BlockRole, PageKind, PageStatus


@dataclass(frozen=True)
class TextBlock:
    block_id: str
    text: str
    role: BlockRole = BlockRole.PARAGRAPH

    def to_dict(self) -> dict[str, Any]:
        return {"blockId": self.block_id, "text": self.text, "role": self.role.value}


@dataclass(frozen=True)
class ImageBlock:
    block_id: str
    reference: str
    alt_text: str | None = None

    @property
    def needs_alt_text(self) -> bool:
        return self.alt_text is None or self.alt_text.strip() == ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "blockId": self.block_id,
            "reference": self.reference,
            "altText": self.alt_text,
        }


@dataclass
class PageContent:
    page_id: str
    text_blocks: list[TextBlock] = field(default_factory=list)
    image_blocks: list[ImageBlock] = field(default_factory=list)

    def all_blocks_in_order(self) -> list[TextBlock | ImageBlock]:
        ordered: list[TextBlock | ImageBlock] = []
        ordered.extend(self.text_blocks)
        ordered.extend(self.image_blocks)
        return ordered


@dataclass
class Page:
    page_id: str
    document_id: str
    kind: PageKind
    order: int
    status: PageStatus = PageStatus.PENDING
    attempt_count: int = 0
    lease_owner: str | None = None
    lease_expires_at: str | None = None
    artifact_hash: str | None = None
    error: str | None = None


@dataclass
class Job:
    job_id: str
    document_id: str
    status: str
    redaction_version: str
    created_at: str
    updated_at: str
    pages: list[Page] = field(default_factory=list)
    cancel_requested: bool = False


@dataclass(frozen=True)
class PageArtifact:
    page_id: str
    document_id: str
    order: int
    title: str | None
    blocks: list[dict[str, Any]]
    missing_alt_text: list[str]
    redaction_version: str
    content_hash: str
    raw_blocks: list[dict[str, Any]] = field(default_factory=list)
    matched_types: list[str] = field(default_factory=list)
    input_hash: str = ""

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "pageId": self.page_id,
            "documentId": self.document_id,
            "order": self.order,
            "title": self.title,
            "blocks": self.blocks,
            "missingAltText": self.missing_alt_text,
            "redactionVersion": self.redaction_version,
        }

    def compute_hash(self) -> str:
        canonical = json.dumps(
            self.to_canonical_dict(), sort_keys=True, ensure_ascii=False, separators=(",", ":")
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def to_manifest_entry(self) -> dict[str, Any]:
        return {
            "pageId": self.page_id,
            "order": self.order,
            "title": self.title,
            "artifactHash": self.content_hash,
            "missingAltText": list(self.missing_alt_text),
        }


@dataclass(frozen=True)
class Manifest:
    manifest_version: str
    document_id: str
    job_id: str
    redaction_version: str
    pages: list[dict[str, Any]]
    document_title: str | None
    created_at: str

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "manifestVersion": self.manifest_version,
            "documentId": self.document_id,
            "jobId": self.job_id,
            "redactionVersion": self.redaction_version,
            "documentTitle": self.document_title,
            "pages": self.pages,
            "createdAt": self.created_at,
        }

    def compute_hash(self) -> str:
        canonical = json.dumps(
            self.to_canonical_dict(), sort_keys=True, ensure_ascii=False, separators=(",", ":")
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
