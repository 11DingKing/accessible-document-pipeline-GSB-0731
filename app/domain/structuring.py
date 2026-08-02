"""Structuring and deterministic hashing.

Turns extracted page text into typed reading-order blocks (headings and
paragraphs) and computes stable content hashes. No timestamps, attempt
numbers or worker identities ever feed into a hash, so a recovered run
produces byte-identical artifacts. Pure Python.
"""

from __future__ import annotations

import hashlib
import json

from .models import Block, Page, PageArtifact, PageKind
from .redaction import scan_sensitive_types

_HEADING_PREFIX = "HEADING:"


def blocks_from_text(page_id: str, text: str) -> tuple[Block, ...]:
    """Split page text into ordered blocks; ``HEADING:`` lines become headings."""
    blocks: list[Block] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        block_id = f"{page_id}#b{len(blocks)}"
        if stripped.startswith(_HEADING_PREFIX):
            blocks.append(
                Block(block_id=block_id, kind="heading", text=stripped[len(_HEADING_PREFIX):].strip(), level=1)
            )
        else:
            blocks.append(Block(block_id=block_id, kind="paragraph", text=stripped))
    return tuple(blocks)


def canonical_json(data: object) -> str:
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_hex(data: object) -> str:
    return hashlib.sha256(canonical_json(data).encode("utf-8")).hexdigest()


def page_input_hash(
    job_id: str, job_run_epoch: int, document_id: str, page: Page, redaction_version: str
) -> str:
    """Hash of everything a page attempt depends on.

    Includes the job run epoch, so after a re-claim or retry the inputs of
    any older attempt are provably stale.
    """
    return sha256_hex(
        {
            "jobId": job_id,
            "jobRunEpoch": job_run_epoch,
            "documentId": document_id,
            "pageId": page.page_id,
            "pageIndex": page.page_index,
            "kind": str(page.kind),
            "redactionVersion": redaction_version,
        }
    )


def artifact_content(artifact: PageArtifact) -> dict:
    """The full persisted content, including provenance metadata."""
    return {
        **artifact_hash_content(artifact),
        "redactionVersion": artifact.redaction_version,
        "matchedTypes": list(artifact.matched_types),
    }


def artifact_hash_content(artifact: PageArtifact) -> dict:
    """The content a page artifact's hash covers.

    Provenance (which rules version produced it, which types matched) is
    stored but NOT hashed: a reused R1 artifact and a freshly produced R2
    artifact for the same page are the same page, so concurrent schedules
    must converge on one hash. The redaction effect itself is still covered
    because it changes the blocks; the source hash ties it to the input.
    """
    return {
        "documentId": artifact.document_id,
        "pageId": artifact.page_id,
        "pageIndex": artifact.page_index,
        "kind": str(artifact.kind),
        "requiresAltText": artifact.requires_alt_text,
        "sourceHash": artifact.source_hash,
        "blocks": [
            {"blockId": b.block_id, "kind": b.kind, "text": b.text, "level": b.level}
            for b in artifact.blocks
        ],
    }


def build_page_artifact(
    document_id: str,
    page: Page,
    redacted_text: str,
    *,
    raw_text: str,
    redaction_version: str,
) -> PageArtifact:
    """Build a page artifact whose hash depends only on its content."""
    artifact = PageArtifact(
        document_id=document_id,
        page_id=page.page_id,
        page_index=page.page_index,
        kind=page.kind,
        blocks=blocks_from_text(page.page_id, redacted_text),
        requires_alt_text=page.kind is PageKind.SCAN,
        content_hash="",
        redaction_version=redaction_version,
        source_hash=sha256_hex(raw_text),
        matched_types=scan_sensitive_types(raw_text),
    )
    return PageArtifact(
        **{**artifact.__dict__, "content_hash": sha256_hex(artifact_hash_content(artifact))}
    )
