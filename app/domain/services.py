from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from typing import Callable

from .entities import ImageBlock, PageArtifact, PageContent, TextBlock
from .enums import AttemptStatus, BlockRole, PageKind, PageStatus
from .exceptions import (
    AttemptSupersededError,
    JobCancelledError,
    LeaseLostError,
    ManifestAlreadyPublishedError,
    OcrFailedError,
    OcrTimeoutError,
    StaleInputError,
)
from .ports import (
    ClockPort,
    ConverterPort,
    JobRepository,
    OcrPort,
    StoragePort,
)
from .redaction import RedactionService, matched_sensitive_types

log = logging.getLogger(__name__)

MAX_OCR_ATTEMPTS = 3


@dataclass
class ProcessingContext:
    job_id: str
    document_id: str
    redaction_version: str
    worker_id: str
    lease_lost: object | None = None


def compute_input_hash(page_id: str, kind: str, content: PageContent) -> str:
    structure = {
        "pageId": page_id,
        "kind": kind,
        "textBlocks": [
            {"blockId": tb.block_id, "text": tb.text, "role": tb.role.value}
            for tb in content.text_blocks
        ],
        "imageBlocks": [
            {
                "blockId": ib.block_id,
                "reference": ib.reference,
                "hasAltText": not ib.needs_alt_text,
            }
            for ib in content.image_blocks
        ],
    }
    canonical = json.dumps(
        structure, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class DocumentProcessor:
    def __init__(
        self,
        converter: ConverterPort,
        ocr: OcrPort,
        storage: StoragePort,
        repo: JobRepository,
        redaction: RedactionService,
        clock: ClockPort,
    ) -> None:
        self.converter = converter
        self.ocr = ocr
        self.storage = storage
        self.repo = repo
        self.redaction = redaction
        self.clock = clock
        self.before_page_finalize: Callable[[str, str], None] | None = None

    def process_page(self, ctx: ProcessingContext, page: dict) -> PageArtifact | None:
        page_id = page["page_id"]
        attempt_id = page.get("current_attempt_id")

        existing = self.repo.get_artifact(page_id, ctx.redaction_version)
        if existing is not None:
            log.info(
                "page %s@%s already has artifact %s, skipping",
                page_id,
                ctx.redaction_version,
                existing["content_hash"],
            )
            if attempt_id:
                self.repo.complete_attempt(
                    ctx.job_id,
                    page_id,
                    attempt_id,
                    status=AttemptStatus.COMPLETED.value,
                    content_hash=existing["content_hash"],
                    error=None,
                    finished_at=self.clock.now_iso(),
                    redaction_version=ctx.redaction_version,
                )
            return _artifact_from_row(existing)

        content = self.converter.convert_page(ctx.document_id, page_id, page["kind"])

        if attempt_id:
            self._verify_attempt_still_active(ctx, page_id, attempt_id, None)

        if page["kind"] == PageKind.SCAN.value:
            content = self._run_ocr(ctx, page_id, content, page)

        input_hash = compute_input_hash(page_id, page["kind"], content)

        if attempt_id:
            self.repo.record_attempt_input(
                ctx.job_id,
                page_id,
                attempt_id,
                input_hash,
                redaction_version=ctx.redaction_version,
            )
            self._verify_attempt_still_active(ctx, page_id, attempt_id, input_hash)

        artifact = self._build_artifact(ctx, page, content, input_hash)

        artifact_key = (
            f"artifacts/{ctx.document_id}/{page_id}/"
            f"{ctx.redaction_version}/{artifact.content_hash}.json"
        )
        if not self.storage.artifact_exists(artifact_key):
            payload = json.dumps(
                artifact.to_canonical_dict(),
                sort_keys=True,
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
            self.storage.store_artifact(artifact_key, payload)

        if self.before_page_finalize is not None:
            self.before_page_finalize(page_id, attempt_id or "")

        artifact_row = {
            "page_id": page_id,
            "document_id": ctx.document_id,
            "job_id": ctx.job_id,
            "order_index": page["order_index"],
            "title": artifact.title,
            "blocks_json": json.dumps(artifact.blocks, ensure_ascii=False),
            "raw_blocks_json": json.dumps(artifact.raw_blocks, ensure_ascii=False),
            "matched_types_json": json.dumps(
                artifact.matched_types, ensure_ascii=False
            ),
            "input_hash": artifact.input_hash,
            "missing_alt_text_json": json.dumps(
                artifact.missing_alt_text, ensure_ascii=False
            ),
            "redaction_version": artifact.redaction_version,
            "content_hash": artifact.content_hash,
            "storage_key": artifact_key,
        }

        try:
            if attempt_id:
                self._verify_attempt_still_active(ctx, page_id, attempt_id, input_hash)
                finalized = self.repo.complete_page(
                    ctx.job_id,
                    page_id,
                    artifact_row,
                    owner=ctx.worker_id,
                    attempt_id=attempt_id,
                    completed_at=self.clock.now_iso(),
                )
            else:
                self.repo.save_artifact(artifact_row)
                finalized = self.repo.update_page(
                    ctx.job_id,
                    page_id,
                    {
                        "status": PageStatus.COMPLETED.value,
                        "artifact_hash": artifact.content_hash,
                        "error": None,
                        "lease_owner": None,
                        "lease_expires_at": None,
                        "updated_at": self.clock.now_iso(),
                    },
                )
            if not finalized:
                raise AttemptSupersededError(
                    f"attempt {attempt_id} for page {page_id} was fenced out at finalize"
                )
        except (LeaseLostError, AttemptSupersededError, StaleInputError):
            log.warning(
                "worker %s late write for page %s attempt %s rejected",
                ctx.worker_id,
                page_id,
                attempt_id,
            )
            if attempt_id:
                self.repo.complete_attempt(
                    ctx.job_id,
                    page_id,
                    attempt_id,
                    status=AttemptStatus.REJECTED.value,
                    content_hash=artifact.content_hash,
                    error="late write rejected: lease or attempt superseded",
                    finished_at=self.clock.now_iso(),
                    redaction_version=ctx.redaction_version,
                )
            raise

        if attempt_id:
            self.repo.complete_attempt(
                ctx.job_id,
                page_id,
                attempt_id,
                status=AttemptStatus.COMPLETED.value,
                content_hash=artifact.content_hash,
                error=None,
                finished_at=self.clock.now_iso(),
                redaction_version=ctx.redaction_version,
            )
        return artifact

    def _verify_attempt_still_active(
        self,
        ctx: ProcessingContext,
        page_id: str,
        attempt_id: str,
        input_hash: str | None,
    ) -> None:
        if ctx.lease_lost is not None and ctx.lease_lost.is_set():
            raise LeaseLostError(
                f"worker {ctx.worker_id} lease renewal failed for page {page_id}"
            )
        current = self.repo.get_page(ctx.job_id, page_id)
        if current is None:
            raise AttemptSupersededError(f"page {page_id} disappeared")
        if current["current_attempt_id"] != attempt_id:
            raise AttemptSupersededError(
                f"attempt {attempt_id} is no longer current for page {page_id}"
            )
        if current["lease_owner"] != ctx.worker_id:
            raise LeaseLostError(
                f"worker {ctx.worker_id} no longer owns lease on page {page_id}"
            )
        if input_hash is not None:
            recorded = self.repo.list_attempts(ctx.job_id, page_id)
            for a in recorded:
                if (
                    a["attempt_id"] == attempt_id
                    and a["input_hash"] is not None
                    and a["input_hash"] != input_hash
                ):
                    raise StaleInputError(
                        f"input hash mismatch for attempt {attempt_id} on page {page_id}"
                    )

    def _run_ocr(
        self,
        ctx: ProcessingContext,
        page_id: str,
        content: PageContent,
        page: dict,
    ) -> PageContent:
        text_blocks: list[TextBlock] = []
        for img in content.image_blocks:
            raw = self._ocr_with_retry(img.reference, page)
            text_blocks.extend(_parse_ocr_text(img.block_id, raw))
        return PageContent(page_id=page_id, text_blocks=text_blocks, image_blocks=content.image_blocks)

    def _ocr_with_retry(self, image_reference: str, page: dict) -> str:
        attempt = int(page.get("attempt_count") or 0)
        last_error: Exception | None = None
        while attempt < MAX_OCR_ATTEMPTS:
            attempt += 1
            self.repo.update_page(
                page["job_id"], page["page_id"], {"attempt_count": attempt}
            )
            try:
                return self.ocr.extract_text(image_reference, attempt=attempt)
            except OcrTimeoutError as exc:
                last_error = exc
                log.warning("OCR timeout on %s attempt %d", image_reference, attempt)
                continue
        raise OcrFailedError(f"OCR failed after {attempt} attempts: {last_error}")

    def _build_artifact(
        self,
        ctx: ProcessingContext,
        page: dict,
        content: PageContent,
        input_hash: str,
    ) -> PageArtifact:
        blocks: list[dict] = []
        raw_blocks: list[dict] = []
        title: str | None = None
        missing_alt: list[str] = []
        matched: set[str] = set()

        for tb in content.text_blocks:
            raw_block = {
                "blockId": tb.block_id,
                "text": tb.text,
                "role": tb.role.value,
            }
            raw_blocks.append(raw_block)
            redacted = self.redaction.redact(tb.text, ctx.redaction_version)
            block_dict = {
                "blockId": tb.block_id,
                "text": redacted,
                "role": tb.role.value,
            }
            blocks.append(block_dict)
            if title is None and tb.role == BlockRole.HEADING:
                title = redacted
            matched |= set(matched_sensitive_types(tb.text))

        for img in content.image_blocks:
            if img.needs_alt_text:
                missing_alt.append(img.block_id)

        missing_alt = sorted(missing_alt)
        matched_types = sorted(matched)

        artifact = PageArtifact(
            page_id=page["page_id"],
            document_id=ctx.document_id,
            order=int(page["order_index"]),
            title=title,
            blocks=blocks,
            missing_alt_text=missing_alt,
            redaction_version=ctx.redaction_version,
            content_hash="",
            raw_blocks=raw_blocks,
            matched_types=matched_types,
            input_hash=input_hash,
        )
        object.__setattr__(artifact, "content_hash", artifact.compute_hash())
        return artifact

    def rebuild_artifact_from_raw(
        self,
        ctx: ProcessingContext,
        page: dict,
        existing: dict,
    ) -> PageArtifact:
        raw_blocks = json.loads(existing["raw_blocks_json"])
        content = PageContent(
            page_id=page["page_id"],
            text_blocks=[
                TextBlock(
                    block_id=b["blockId"],
                    text=b["text"],
                    role=BlockRole(b["role"]),
                )
                for b in raw_blocks
                if b.get("role") in ("heading", "paragraph")
            ],
            image_blocks=[],
        )
        input_hash = existing.get("input_hash") or compute_input_hash(
            page["page_id"], page["kind"], content
        )
        return self._build_artifact(ctx, page, content, input_hash)

    def materialize_rebuilt_artifact(
        self,
        ctx: ProcessingContext,
        page: dict,
        existing: dict,
    ) -> PageArtifact:
        artifact = self.rebuild_artifact_from_raw(ctx, page, existing)
        artifact_key = (
            f"artifacts/{ctx.document_id}/{page['page_id']}/"
            f"{ctx.redaction_version}/{artifact.content_hash}.json"
        )
        if not self.storage.artifact_exists(artifact_key):
            payload = json.dumps(
                artifact.to_canonical_dict(),
                sort_keys=True,
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
            self.storage.store_artifact(artifact_key, payload)
        self.repo.save_artifact(
            {
                "page_id": page["page_id"],
                "document_id": ctx.document_id,
                "job_id": ctx.job_id,
                "order_index": page["order_index"],
                "title": artifact.title,
                "blocks_json": json.dumps(artifact.blocks, ensure_ascii=False),
                "raw_blocks_json": json.dumps(artifact.raw_blocks, ensure_ascii=False),
                "matched_types_json": json.dumps(
                    artifact.matched_types, ensure_ascii=False
                ),
                "input_hash": artifact.input_hash,
                "missing_alt_text_json": json.dumps(
                    artifact.missing_alt_text, ensure_ascii=False
                ),
                "redaction_version": artifact.redaction_version,
                "content_hash": artifact.content_hash,
                "storage_key": artifact_key,
            }
        )
        self.repo.update_page(
            ctx.job_id,
            page["page_id"],
            {
                "status": PageStatus.COMPLETED.value,
                "artifact_hash": artifact.content_hash,
                "updated_at": self.clock.now_iso(),
            },
        )
        return artifact


class ManifestPublisher:
    def __init__(
        self,
        storage: StoragePort,
        repo: JobRepository,
        clock: ClockPort,
        redaction: RedactionService,
    ) -> None:
        self.storage = storage
        self.repo = repo
        self.clock = clock
        self.redaction = redaction

    def try_publish(self, ctx: ProcessingContext) -> bool:
        job = self.repo.get_job(ctx.job_id)
        if job is None:
            return False
        if job["cancel_requested"] or job["status"] == "CANCELLED":
            return False
        if self.repo.get_manifest(ctx.job_id, ctx.redaction_version) is not None:
            return False

        counts = self.repo.count_pages_by_status(ctx.job_id)
        if counts.get("COMPLETED", 0) == 0:
            return False
        if counts.get("PENDING", 0) or counts.get("PROCESSING", 0):
            return False
        if counts.get("FAILED", 0):
            self.repo.update_job_status(ctx.job_id, "FAILED", self.clock.now_iso())
            return False

        artifacts = self.repo.list_artifacts(ctx.job_id, ctx.redaction_version)
        pages = self.repo.list_pages(ctx.job_id)
        if len(artifacts) != len(pages):
            return False
        artifacts.sort(key=lambda a: int(a["order_index"]))

        page_entries: list[dict] = []
        document_title: str | None = None
        for art in artifacts:
            entry = {
                "pageId": art["page_id"],
                "order": int(art["order_index"]),
                "title": art["title"],
                "artifactHash": art["content_hash"],
                "missingAltText": json.loads(art["missing_alt_text_json"]),
            }
            page_entries.append(entry)
            if document_title is None and art["title"]:
                document_title = art["title"]

        from .entities import Manifest

        manifest_version = self.redaction.manifest_version_for(ctx.redaction_version)
        manifest = Manifest(
            manifest_version=manifest_version,
            document_id=ctx.document_id,
            job_id=ctx.job_id,
            redaction_version=ctx.redaction_version,
            pages=page_entries,
            document_title=document_title,
            created_at=self.clock.now_iso(),
        )

        manifest_key = (
            f"manifests/{ctx.document_id}/{ctx.redaction_version}/"
            f"{manifest.compute_hash()}.json"
        )
        payload = json.dumps(
            manifest.to_canonical_dict(),
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        if not self.storage.manifest_exists(manifest_key):
            self.storage.store_manifest(manifest_key, payload)

        published = self.repo.publish_manifest(
            {
                "job_id": ctx.job_id,
                "document_id": ctx.document_id,
                "manifest_version": manifest_version,
                "manifest_hash": manifest.compute_hash(),
                "storage_key": manifest_key,
                "redaction_version": ctx.redaction_version,
                "document_title": document_title,
                "pages_json": json.dumps(page_entries, ensure_ascii=False),
                "created_at": manifest.created_at,
            }
        )
        if published:
            log.info(
                "published %s manifest %s for job %s",
                manifest_version,
                manifest.compute_hash(),
                ctx.job_id,
            )
            return True
        log.info(
            "manifest for job %s@%s already published by another worker",
            ctx.job_id,
            ctx.redaction_version,
        )
        return False


def _parse_ocr_text(source_block_id: str, raw: str) -> list[TextBlock]:
    blocks: list[TextBlock] = []
    counter = 0
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        counter += 1
        block_id = f"{source_block_id}-ocr-{counter}"
        if line.startswith("HEADING:"):
            text = line[len("HEADING:"):].strip()
            blocks.append(TextBlock(block_id=block_id, text=text, role=BlockRole.HEADING))
        else:
            blocks.append(TextBlock(block_id=block_id, text=line, role=BlockRole.PARAGRAPH))
    return blocks


def _artifact_from_row(row: dict) -> PageArtifact:
    return PageArtifact(
        page_id=row["page_id"],
        document_id=row["document_id"],
        order=int(row["order_index"]),
        title=row["title"],
        blocks=json.loads(row["blocks_json"]),
        missing_alt_text=json.loads(row["missing_alt_text_json"]),
        redaction_version=row["redaction_version"],
        content_hash=row["content_hash"],
        raw_blocks=json.loads(row.get("raw_blocks_json", "[]")),
        matched_types=json.loads(row.get("matched_types_json", "[]")),
        input_hash=row.get("input_hash", ""),
    )
