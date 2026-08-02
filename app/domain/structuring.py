"""Turn raw page text into ordered, hashed accessibility blocks.

Pure Python: no FastAPI, no vendor SDKs, no I/O.
"""
from __future__ import annotations

import hashlib
import json

from .models import Block, Page, PageArtifact, PageKind
from .redaction import redact_text, scan_sensitive_types

_HEADING_PREFIX = "HEADING:"


def blocks_from_text(text: str) -> tuple[Block, ...]:
    """Split page text into ordered blocks; ``HEADING:`` lines become headings."""
    blocks: list[Block] = []
    for index, line in enumerate(text.splitlines()):
        stripped = line.strip()
        if not stripped:
            continue
        block_id = f"b{index}"
        if stripped.startswith(_HEADING_PREFIX):
            heading = stripped[len(_HEADING_PREFIX):].strip()
            blocks.append(Block(block_id=block_id, kind="heading", text=heading, level=1))
        else:
            blocks.append(Block(block_id=block_id, kind="paragraph", text=stripped, level=None))
    return tuple(blocks)


def canonical_json(payload) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_hex(payload) -> str:
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def page_input_hash(page: Page, redaction_version: str, job_run_epoch: int) -> str:
    """Hash of everything a page attempt depends on.

    Includes the job run epoch, so after a re-claim or retry the inputs of
    any older attempt are provably stale.
    """
    return sha256_hex(
        {
            "page_id": page.page_id,
            "page_index": page.page_index,
            "kind": str(page.kind),
            "redaction_version": redaction_version,
            "job_run_epoch": job_run_epoch,
        }
    )


def artifact_hash_content(
    document_id: str,
    page: Page,
    blocks: tuple[Block, ...],
    requires_alt_text: bool,
    source_hash: str,
) -> dict:
    """The content that defines a page artifact's identity hash."""
    return {
        "document_id": document_id,
        "page_id": page.page_id,
        "page_index": page.page_index,
        "kind": str(page.kind),
        "requires_alt_text": requires_alt_text,
        "source_hash": source_hash,
        "blocks": [
            {"block_id": b.block_id, "kind": b.kind, "text": b.text, "level": b.level}
            for b in blocks
        ],
    }


def build_page_artifact(
    document_id: str,
    page: Page,
    raw_text: str,
    redaction_version: str,
) -> PageArtifact:
    """Build a page artifact whose hash depends only on its content."""
    matched_types = scan_sensitive_types(raw_text)
    redacted = redact_text(raw_text, redaction_version)
    blocks = blocks_from_text(redacted)
    # A scan page with no recognized text still needs alternative text authored.
    requires_alt_text = page.kind == PageKind.SCAN and not any(
        b.kind == "paragraph" for b in blocks
    )
    source_hash = sha256_hex({"raw_text": raw_text})
    content_hash = sha256_hex(
        artifact_hash_content(document_id, page, blocks, requires_alt_text, source_hash)
    )
    return PageArtifact(
        document_id=document_id,
        page_id=page.page_id,
        page_index=page.page_index,
        kind=page.kind,
        blocks=blocks,
        requires_alt_text=requires_alt_text,
        content_hash=content_hash,
        source_hash=source_hash,
        redaction_version=redaction_version,
        matched_types=matched_types,
    )
