"""SQLite implementation of the storage port.

Thread-safe (single connection guarded by an RLock). Every multi-step
transition — claim, cancel, publish — runs inside one transaction so the
invariants hold under concurrent workers and cancellation races:

- page artifacts keyed by (document_id, page_id), inserted idempotently
- at most one manifest per document (UNIQUE), never updated after insert
- publish checks cancellation and lease ownership in the same transaction
"""

from __future__ import annotations

import json
import sqlite3
import threading

from app.domain.exceptions import ArtifactConflict, DuplicateDocument
from app.domain.models import (
    Block,
    Document,
    Job,
    JobStatus,
    Manifest,
    Page,
    PageArtifact,
    PageKind,
)
from app.domain.ports import PublishOutcome
from app.domain.structuring import canonical_json

_SCHEMA = """
CREATE TABLE IF NOT EXISTS documents (
    document_id TEXT PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS pages (
    document_id TEXT NOT NULL,
    page_id     TEXT NOT NULL,
    page_index  INTEGER NOT NULL,
    kind        TEXT NOT NULL,
    PRIMARY KEY (document_id, page_id)
);
CREATE TABLE IF NOT EXISTS jobs (
    job_id            TEXT PRIMARY KEY,
    document_id       TEXT NOT NULL,
    status            TEXT NOT NULL,
    redaction_version TEXT NOT NULL,
    attempts          INTEGER NOT NULL,
    worker_id         TEXT,
    lease_expires_at  REAL,
    error             TEXT,
    created_at        REAL NOT NULL,
    updated_at        REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS page_artifacts (
    document_id   TEXT NOT NULL,
    page_id       TEXT NOT NULL,
    page_index    INTEGER NOT NULL,
    kind          TEXT NOT NULL,
    content_json  TEXT NOT NULL,
    content_hash  TEXT NOT NULL,
    PRIMARY KEY (document_id, page_id)
);
CREATE TABLE IF NOT EXISTS manifests (
    manifest_id   TEXT PRIMARY KEY,
    document_id   TEXT NOT NULL UNIQUE,
    manifest_hash TEXT NOT NULL,
    content_json  TEXT NOT NULL,
    published_at  REAL NOT NULL
);
"""


class SqliteStorage:
    def __init__(self, path: str = ":memory:") -> None:
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._lock = threading.RLock()
        with self._lock, self._conn:
            self._conn.executescript(_SCHEMA)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # -- documents ---------------------------------------------------------

    def create_document(self, document: Document) -> None:
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT document_id FROM documents WHERE document_id = ?", (document.document_id,)
            ).fetchone()
            if row is not None:
                existing = self._load_document(document.document_id)
                if [p.page_id for p in existing.pages] != [p.page_id for p in document.pages]:
                    raise DuplicateDocument(
                        f"document {document.document_id} already registered with different pages"
                    )
                return  # idempotent re-registration
            self._conn.execute("INSERT INTO documents (document_id) VALUES (?)", (document.document_id,))
            self._conn.executemany(
                "INSERT INTO pages (document_id, page_id, page_index, kind) VALUES (?, ?, ?, ?)",
                [(document.document_id, p.page_id, p.page_index, str(p.kind)) for p in document.pages],
            )

    def get_document(self, document_id: str) -> Document | None:
        with self._lock:
            return self._load_document(document_id)

    def _load_document(self, document_id: str) -> Document | None:
        row = self._conn.execute(
            "SELECT document_id FROM documents WHERE document_id = ?", (document_id,)
        ).fetchone()
        if row is None:
            return None
        pages = self._conn.execute(
            "SELECT page_id, page_index, kind FROM pages WHERE document_id = ? ORDER BY page_index",
            (document_id,),
        ).fetchall()
        return Document(
            document_id=document_id,
            pages=tuple(Page(p["page_id"], p["page_index"], PageKind(p["kind"])) for p in pages),
        )

    # -- jobs ----------------------------------------------------------------

    def create_job(self, job: Job) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                """INSERT INTO jobs
                   (job_id, document_id, status, redaction_version, attempts,
                    worker_id, lease_expires_at, error, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    job.job_id, job.document_id, str(job.status), job.redaction_version,
                    job.attempts, job.worker_id, job.lease_expires_at, job.error,
                    job.created_at, job.updated_at,
                ),
            )

    def get_job(self, job_id: str) -> Job | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            return self._row_to_job(row) if row else None

    def claim_next_job(self, worker_id: str, now: float, lease_seconds: float) -> Job | None:
        with self._lock, self._conn:
            row = self._conn.execute(
                """SELECT job_id FROM jobs
                   WHERE status = ?
                      OR (status = ? AND lease_expires_at IS NOT NULL AND lease_expires_at < ?)
                   ORDER BY created_at LIMIT 1""",
                (str(JobStatus.QUEUED), str(JobStatus.RUNNING), now),
            ).fetchone()
            if row is None:
                return None
            lease_until = now + lease_seconds
            updated = self._conn.execute(
                """UPDATE jobs
                   SET status = ?, worker_id = ?, lease_expires_at = ?,
                       attempts = attempts + 1, error = NULL, updated_at = ?
                   WHERE job_id = ?
                     AND (status = ? OR (status = ? AND lease_expires_at < ?))""",
                (
                    str(JobStatus.RUNNING), worker_id, lease_until, now, row["job_id"],
                    str(JobStatus.QUEUED), str(JobStatus.RUNNING), now,
                ),
            )
            if updated.rowcount == 0:
                return None  # lost the race to another worker
            return self.get_job(row["job_id"])

    def renew_lease(self, job_id: str, worker_id: str, new_expires_at: float) -> bool:
        with self._lock, self._conn:
            updated = self._conn.execute(
                """UPDATE jobs SET lease_expires_at = ?, updated_at = ?
                   WHERE job_id = ? AND worker_id = ? AND status = ?""",
                (new_expires_at, new_expires_at, job_id, worker_id, str(JobStatus.RUNNING)),
            )
            return updated.rowcount == 1

    def mark_job_failed(self, job_id: str, worker_id: str, error: str, now: float) -> bool:
        with self._lock, self._conn:
            updated = self._conn.execute(
                """UPDATE jobs SET status = ?, error = ?, lease_expires_at = NULL, updated_at = ?
                   WHERE job_id = ? AND worker_id = ? AND status = ?""",
                (str(JobStatus.FAILED), error, now, job_id, worker_id, str(JobStatus.RUNNING)),
            )
            return updated.rowcount == 1

    def cancel_job(self, job_id: str, now: float) -> Job | None:
        with self._lock, self._conn:
            updated = self._conn.execute(
                """UPDATE jobs SET status = ?, lease_expires_at = NULL, updated_at = ?
                   WHERE job_id = ? AND status IN (?, ?)""",
                (str(JobStatus.CANCELLED), now, job_id, str(JobStatus.QUEUED), str(JobStatus.RUNNING)),
            )
            if updated.rowcount == 0:
                return None
            return self.get_job(job_id)

    def requeue_job(self, job_id: str, now: float) -> Job | None:
        with self._lock, self._conn:
            updated = self._conn.execute(
                """UPDATE jobs SET status = ?, worker_id = NULL, lease_expires_at = NULL,
                                  error = NULL, updated_at = ?
                   WHERE job_id = ? AND status = ?""",
                (str(JobStatus.QUEUED), now, job_id, str(JobStatus.FAILED)),
            )
            if updated.rowcount == 0:
                return None
            return self.get_job(job_id)

    def _row_to_job(self, row: sqlite3.Row) -> Job:
        return Job(
            job_id=row["job_id"],
            document_id=row["document_id"],
            status=JobStatus(row["status"]),
            redaction_version=row["redaction_version"],
            attempts=row["attempts"],
            worker_id=row["worker_id"],
            lease_expires_at=row["lease_expires_at"],
            error=row["error"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    # -- page artifacts --------------------------------------------------------

    def get_page_artifact(self, document_id: str, page_id: str) -> PageArtifact | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM page_artifacts WHERE document_id = ? AND page_id = ?",
                (document_id, page_id),
            ).fetchone()
            return self._row_to_artifact(row) if row else None

    def list_page_artifacts(self, document_id: str) -> list[PageArtifact]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM page_artifacts WHERE document_id = ? ORDER BY page_index",
                (document_id,),
            ).fetchall()
            return [self._row_to_artifact(r) for r in rows]

    def save_page_artifact(self, artifact: PageArtifact) -> PageArtifact:
        with self._lock, self._conn:
            existing = self.get_page_artifact(artifact.document_id, artifact.page_id)
            if existing is not None:
                if existing.content_hash != artifact.content_hash:
                    raise ArtifactConflict(
                        f"page {artifact.page_id} already has artifact with different content"
                    )
                return existing
            content = {
                "documentId": artifact.document_id,
                "pageId": artifact.page_id,
                "pageIndex": artifact.page_index,
                "kind": str(artifact.kind),
                "requiresAltText": artifact.requires_alt_text,
                "blocks": [
                    {"blockId": b.block_id, "kind": b.kind, "text": b.text, "level": b.level}
                    for b in artifact.blocks
                ],
            }
            self._conn.execute(
                """INSERT INTO page_artifacts
                   (document_id, page_id, page_index, kind, content_json, content_hash)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    artifact.document_id, artifact.page_id, artifact.page_index,
                    str(artifact.kind), canonical_json(content), artifact.content_hash,
                ),
            )
            return artifact

    def _row_to_artifact(self, row: sqlite3.Row) -> PageArtifact:
        content = json.loads(row["content_json"])
        blocks = tuple(
            Block(block_id=b["blockId"], kind=b["kind"], text=b["text"], level=b.get("level"))
            for b in content["blocks"]
        )
        return PageArtifact(
            document_id=row["document_id"],
            page_id=row["page_id"],
            page_index=row["page_index"],
            kind=PageKind(row["kind"]),
            blocks=blocks,
            requires_alt_text=bool(content["requiresAltText"]),
            content_hash=row["content_hash"],
        )

    # -- manifest ----------------------------------------------------------------

    def publish_manifest(self, job_id: str, worker_id: str, manifest: Manifest) -> PublishOutcome:
        with self._lock, self._conn:
            job = self.get_job(job_id)
            if job is None or job.status is JobStatus.CANCELLED:
                return PublishOutcome(status="CANCELLED")
            if job.status is not JobStatus.RUNNING or job.worker_id != worker_id:
                return PublishOutcome(status="LEASE_LOST")

            existing = self.get_manifest(manifest.document_id)
            if existing is not None:
                if existing.manifest_hash != manifest.manifest_hash:
                    raise ArtifactConflict(
                        f"document {manifest.document_id} already has a different manifest"
                    )
                adopted = existing
            else:
                self._conn.execute(
                    """INSERT INTO manifests
                       (manifest_id, document_id, manifest_hash, content_json, published_at)
                       VALUES (?, ?, ?, ?, ?)""",
                    (
                        manifest.manifest_id, manifest.document_id, manifest.manifest_hash,
                        self._manifest_json(manifest), manifest.published_at,
                    ),
                )
                adopted = manifest

            updated = self._conn.execute(
                """UPDATE jobs SET status = ?, lease_expires_at = NULL, error = NULL, updated_at = ?
                   WHERE job_id = ? AND worker_id = ? AND status = ?""",
                (str(JobStatus.SUCCEEDED), manifest.published_at, job_id, worker_id,
                 str(JobStatus.RUNNING)),
            )
            if updated.rowcount == 0:
                raise ArtifactConflict("job state changed during publish; transaction rolled back")
            return PublishOutcome(
                status="ADOPTED" if existing is not None else "PUBLISHED", manifest=adopted
            )

    def get_manifest(self, document_id: str) -> Manifest | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM manifests WHERE document_id = ?", (document_id,)
            ).fetchone()
            if row is None:
                return None
            content = json.loads(row["content_json"])
            return Manifest(
                manifest_id=row["manifest_id"],
                document_id=row["document_id"],
                manifest_version=content["manifestVersion"],
                redaction_version=content["redactionVersion"],
                page_entries=tuple(content["pages"]),
                outline=tuple(content["outline"]),
                reading_order=tuple(content["readingOrder"]),
                pending_alt_text=tuple(content["pendingAltText"]),
                manifest_hash=row["manifest_hash"],
                published_at=row["published_at"],
            )

    def _manifest_json(self, manifest: Manifest) -> str:
        return canonical_json(
            {
                "manifestVersion": manifest.manifest_version,
                "documentId": manifest.document_id,
                "redactionVersion": manifest.redaction_version,
                "pages": list(manifest.page_entries),
                "outline": list(manifest.outline),
                "readingOrder": list(manifest.reading_order),
                "pendingAltText": list(manifest.pending_alt_text),
            }
        )
