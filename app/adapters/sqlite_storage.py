"""SQLite-backed storage with lease fencing, an attempt ledger, and
immutable, content-hashed manifests.

Transactions and immutability guarantees live here; the domain layer stays
free of SQL. Concurrency safety comes from a process-wide re-entrant lock plus
optimistic UPDATE ... WHERE guards, so two workers cannot both win a job,
duplicate a page artifact, or publish two final manifests.
"""
from __future__ import annotations

import json
import sqlite3
import threading

from app.domain.exceptions import ArtifactConflict, DuplicateDocument
from app.domain.models import (
    AttemptStatus,
    Block,
    Document,
    Job,
    JobStatus,
    Manifest,
    Page,
    PageArtifact,
    PageAttempt,
    PageKind,
)
from app.domain.ports import AttemptOutcome, PublishOutcome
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
    document_id      TEXT NOT NULL,
    page_id          TEXT NOT NULL,
    artifact_version TEXT NOT NULL,
    page_index       INTEGER NOT NULL,
    kind             TEXT NOT NULL,
    content_json     TEXT NOT NULL,
    content_hash     TEXT NOT NULL,
    PRIMARY KEY (document_id, page_id, artifact_version)
);
CREATE TABLE IF NOT EXISTS page_attempts (
    attempt_id     TEXT PRIMARY KEY,
    job_id         TEXT NOT NULL,
    document_id    TEXT NOT NULL,
    page_id        TEXT NOT NULL,
    worker_id      TEXT NOT NULL,
    ordinal        INTEGER NOT NULL,
    job_run_epoch  INTEGER NOT NULL,
    input_hash     TEXT NOT NULL,
    status         TEXT NOT NULL,
    error          TEXT,
    started_at     REAL NOT NULL,
    finished_at    REAL
);
CREATE TABLE IF NOT EXISTS manifests (
    manifest_id      TEXT PRIMARY KEY,
    document_id      TEXT NOT NULL,
    manifest_version TEXT NOT NULL,
    manifest_hash    TEXT NOT NULL,
    content_json     TEXT NOT NULL,
    published_at     REAL NOT NULL,
    UNIQUE (document_id, manifest_version)
);
CREATE TABLE IF NOT EXISTS manifest_pages (
    manifest_id  TEXT NOT NULL,
    page_id      TEXT NOT NULL,
    page_index   INTEGER NOT NULL,
    content_hash TEXT NOT NULL,
    PRIMARY KEY (manifest_id, page_id)
);
"""


class SqliteStorage:
    def __init__(self, path: str = ":memory:"):
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._lock = threading.RLock()
        self._conn.executescript(_SCHEMA)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # -- documents ---------------------------------------------------------
    def create_document(self, document: Document) -> Document:
        with self._lock:
            existing = self._conn.execute(
                "SELECT document_id FROM documents WHERE document_id = ?",
                (document.document_id,),
            ).fetchone()
            if existing is not None:
                current = self._load_document(document.document_id)
                current_specs = [(p.page_id, p.page_index, str(p.kind)) for p in current.pages]
                new_specs = [(p.page_id, p.page_index, str(p.kind)) for p in document.pages]
                if current_specs != new_specs:
                    raise DuplicateDocument(
                        f"document {document.document_id} already registered with different pages"
                    )
                return current
            self._conn.execute(
                "INSERT INTO documents (document_id) VALUES (?)", (document.document_id,)
            )
            self._conn.executemany(
                "INSERT INTO pages (document_id, page_id, page_index, kind) VALUES (?, ?, ?, ?)",
                [
                    (document.document_id, p.page_id, p.page_index, str(p.kind))
                    for p in document.pages
                ],
            )
            self._conn.commit()
            return self._load_document(document.document_id)

    def get_document(self, document_id: str) -> Document | None:
        with self._lock:
            return self._load_document(document_id)

    def _load_document(self, document_id: str) -> Document | None:
        row = self._conn.execute(
            "SELECT document_id FROM documents WHERE document_id = ?", (document_id,)
        ).fetchone()
        if row is None:
            return None
        page_rows = self._conn.execute(
            "SELECT page_id, page_index, kind FROM pages WHERE document_id = ? ORDER BY page_index",
            (document_id,),
        ).fetchall()
        pages = tuple(
            Page(page_id=r["page_id"], page_index=r["page_index"], kind=PageKind(r["kind"]))
            for r in page_rows
        )
        return Document(document_id=document_id, pages=pages)

    # -- jobs --------------------------------------------------------------
    def create_job(self, job: Job) -> Job:
        with self._lock:
            self._conn.execute(
                """INSERT INTO jobs
                   (job_id, document_id, status, redaction_version, attempts,
                    worker_id, lease_expires_at, error, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    job.job_id,
                    job.document_id,
                    str(job.status),
                    job.redaction_version,
                    job.attempts,
                    job.worker_id,
                    job.lease_expires_at,
                    job.error,
                    job.created_at,
                    job.updated_at,
                ),
            )
            self._conn.commit()
            return job

    def get_job(self, job_id: str) -> Job | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            return self._row_to_job(row) if row else None

    def claim_next_job(self, worker_id: str, now: float, lease_seconds: float) -> Job | None:
        with self._lock:
            row = self._conn.execute(
                """SELECT job_id FROM jobs
                   WHERE status = ?
                      OR (status = ? AND lease_expires_at IS NOT NULL AND lease_expires_at < ?)
                   ORDER BY created_at LIMIT 1""",
                (str(JobStatus.QUEUED), str(JobStatus.RUNNING), now),
            ).fetchone()
            if row is None:
                return None
            job_id = row["job_id"]
            lease_expires = now + lease_seconds
            cur = self._conn.execute(
                """UPDATE jobs
                   SET status = ?, worker_id = ?, lease_expires_at = ?,
                       attempts = attempts + 1, error = NULL, updated_at = ?
                   WHERE job_id = ?
                     AND (status = ? OR (status = ? AND lease_expires_at < ?))""",
                (
                    str(JobStatus.RUNNING),
                    worker_id,
                    lease_expires,
                    now,
                    job_id,
                    str(JobStatus.QUEUED),
                    str(JobStatus.RUNNING),
                    now,
                ),
            )
            self._conn.commit()
            if cur.rowcount == 0:
                return None
            return self.get_job(job_id)

    def renew_lease(self, job_id: str, worker_id: str, now: float, lease_seconds: float) -> bool:
        with self._lock:
            cur = self._conn.execute(
                """UPDATE jobs SET lease_expires_at = ?, updated_at = ?
                   WHERE job_id = ? AND worker_id = ? AND status = ?""",
                (now + lease_seconds, now, job_id, worker_id, str(JobStatus.RUNNING)),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def mark_job_failed(self, job_id: str, worker_id: str, error: str, now: float) -> bool:
        with self._lock:
            cur = self._conn.execute(
                """UPDATE jobs SET status = ?, error = ?, lease_expires_at = NULL, updated_at = ?
                   WHERE job_id = ? AND worker_id = ? AND status = ?""",
                (str(JobStatus.FAILED), error, now, job_id, worker_id, str(JobStatus.RUNNING)),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def cancel_job(self, job_id: str, now: float) -> Job | None:
        with self._lock:
            self._conn.execute(
                """UPDATE jobs SET status = ?, lease_expires_at = NULL, updated_at = ?
                   WHERE job_id = ? AND status IN (?, ?)""",
                (
                    str(JobStatus.CANCELLED),
                    now,
                    job_id,
                    str(JobStatus.QUEUED),
                    str(JobStatus.RUNNING),
                ),
            )
            self._conn.commit()
            return self.get_job(job_id)

    def requeue_job(self, job_id: str, now: float) -> Job | None:
        with self._lock:
            self._conn.execute(
                """UPDATE jobs SET status = ?, worker_id = NULL, lease_expires_at = NULL,
                                  error = NULL, updated_at = ?
                   WHERE job_id = ? AND status = ?""",
                (str(JobStatus.QUEUED), now, job_id, str(JobStatus.FAILED)),
            )
            self._conn.commit()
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

    # -- page artifacts ----------------------------------------------------
    def get_page_artifact(
        self, document_id: str, page_id: str, artifact_version: str
    ) -> PageArtifact | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM page_artifacts WHERE document_id = ? AND page_id = ? AND artifact_version = ?",
                (document_id, page_id, artifact_version),
            ).fetchone()
            return self._row_to_artifact(row) if row else None

    def list_page_artifacts(
        self, document_id: str, artifact_version: str | None = None
    ) -> tuple[PageArtifact, ...]:
        with self._lock:
            if artifact_version is None:
                rows = self._conn.execute(
                    "SELECT * FROM page_artifacts WHERE document_id = ? ORDER BY page_index, artifact_version",
                    (document_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM page_artifacts WHERE document_id = ? AND artifact_version = ? ORDER BY page_index",
                    (document_id, artifact_version),
                ).fetchall()
            return tuple(self._row_to_artifact(r) for r in rows)

    def adopt_page_artifact(self, artifact: PageArtifact) -> PageArtifact:
        with self._lock:
            self._insert_artifact(artifact)
            self._conn.commit()
            return artifact

    def _insert_artifact(self, artifact: PageArtifact) -> None:
        existing = self.get_page_artifact(
            artifact.document_id, artifact.page_id, artifact.redaction_version
        )
        if existing is not None:
            if existing.content_hash != artifact.content_hash:
                raise ArtifactConflict(
                    f"page {artifact.page_id} already has a {artifact.redaction_version} "
                    f"artifact with different content"
                )
            return
        self._conn.execute(
            """INSERT INTO page_artifacts
               (document_id, page_id, artifact_version, page_index, kind, content_json, content_hash)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                artifact.document_id,
                artifact.page_id,
                artifact.redaction_version,
                artifact.page_index,
                str(artifact.kind),
                canonical_json(_artifact_content(artifact)),
                artifact.content_hash,
            ),
        )

    def _row_to_artifact(self, row: sqlite3.Row) -> PageArtifact:
        content = json.loads(row["content_json"])
        blocks = tuple(
            Block(
                block_id=b["blockId"],
                kind=b["kind"],
                text=b["text"],
                level=b.get("level"),
            )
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
            source_hash=content["sourceHash"],
            redaction_version=content["redactionVersion"],
            matched_types=tuple(content["matchedTypes"]),
        )

    # -- page attempts (fenced ledger) ------------------------------------
    def begin_page_attempt(
        self, job_id: str, page_id: str, worker_id: str, job_run_epoch: int,
        input_hash: str, now: float,
    ) -> PageAttempt:
        with self._lock:
            job = self.get_job(job_id)
            if not self._holds_lease(job, worker_id):
                # Fenced: only the current lease holder may open an attempt.
                raise ArtifactConflict("worker does not hold the lease for this job")
            document_id = job.document_id
            row = self._conn.execute(
                "SELECT COALESCE(MAX(ordinal), 0) + 1 AS n FROM page_attempts WHERE document_id = ? AND page_id = ?",
                (document_id, page_id),
            ).fetchone()
            ordinal = row["n"]
            attempt = PageAttempt(
                attempt_id=_new_attempt_id(),
                job_id=job_id,
                document_id=document_id,
                page_id=page_id,
                worker_id=worker_id,
                ordinal=ordinal,
                job_run_epoch=job_run_epoch,
                input_hash=input_hash,
                status=AttemptStatus.STARTED,
                started_at=now,
            )
            self._conn.execute(
                """INSERT INTO page_attempts
                   (attempt_id, job_id, document_id, page_id, worker_id, ordinal,
                    job_run_epoch, input_hash, status, error, started_at, finished_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, NULL)""",
                (
                    attempt.attempt_id,
                    job_id,
                    document_id,
                    page_id,
                    worker_id,
                    ordinal,
                    job_run_epoch,
                    input_hash,
                    str(AttemptStatus.STARTED),
                    now,
                ),
            )
            self._conn.commit()
            return attempt

    def complete_page_attempt(
        self, attempt_id: str, input_hash: str, artifact: PageArtifact, now: float
    ) -> AttemptOutcome:
        with self._lock:
            reason = self._fenced_attempt(attempt_id, input_hash)
            if reason is not None:
                rejected = self._close_attempt(attempt_id, AttemptStatus.REJECTED, reason, now)
                return AttemptOutcome(status="REJECTED", attempt=rejected, reason=reason)
            self._insert_artifact(artifact)
            closed = self._close_attempt(attempt_id, AttemptStatus.SUCCEEDED, None, now)
            self._conn.commit()
            return AttemptOutcome(status="SUCCEEDED", attempt=closed, artifact=artifact)

    def fail_page_attempt(
        self, attempt_id: str, input_hash: str, error: str, now: float
    ) -> AttemptOutcome:
        with self._lock:
            reason = self._fenced_attempt(attempt_id, input_hash)
            if reason is not None:
                rejected = self._close_attempt(attempt_id, AttemptStatus.REJECTED, reason, now)
                return AttemptOutcome(status="REJECTED", attempt=rejected, reason=reason)
            closed = self._close_attempt(attempt_id, AttemptStatus.FAILED, error, now)
            self._conn.commit()
            return AttemptOutcome(status="FAILED", attempt=closed, reason=error)

    def _fenced_attempt(self, attempt_id: str, input_hash: str) -> str | None:
        """Validate fencing for a completion. Never mutates stored artifacts;
        a still-open late attempt is marked REJECTED so the refusal is auditable.

        Returns a rejection reason, or None if the completion may proceed.
        """
        attempt = self._get_attempt(attempt_id)
        if attempt is None:
            return "UNKNOWN_ATTEMPT"
        if attempt.status != AttemptStatus.STARTED:
            return "ATTEMPT_CLOSED"
        job = self.get_job(attempt.job_id)
        if not self._holds_lease(job, attempt.worker_id):
            return "LEASE_LOST"
        if attempt.job_run_epoch != job.attempts:
            return "STALE_INPUT"
        if attempt.input_hash != input_hash:
            return "INPUT_MISMATCH"
        return None

    @staticmethod
    def _holds_lease(job: Job | None, worker_id: str) -> bool:
        return (
            job is not None
            and job.status == JobStatus.RUNNING
            and job.worker_id == worker_id
            and job.lease_expires_at is not None
        )

    def _get_attempt(self, attempt_id: str) -> PageAttempt | None:
        row = self._conn.execute(
            "SELECT * FROM page_attempts WHERE attempt_id = ?", (attempt_id,)
        ).fetchone()
        return self._row_to_attempt(row) if row else None

    def _close_attempt(
        self, attempt_id: str, status: AttemptStatus, error: str | None, now: float
    ) -> PageAttempt:
        self._conn.execute(
            "UPDATE page_attempts SET status = ?, error = ?, finished_at = ? WHERE attempt_id = ?",
            (str(status), error, now, attempt_id),
        )
        self._conn.commit()
        return self._get_attempt(attempt_id)

    def list_page_attempts(
        self, document_id: str, job_id: str | None = None
    ) -> tuple[PageAttempt, ...]:
        with self._lock:
            if job_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM page_attempts WHERE document_id = ? ORDER BY rowid",
                    (document_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM page_attempts WHERE document_id = ? AND job_id = ? ORDER BY rowid",
                    (document_id, job_id),
                ).fetchall()
            return tuple(self._row_to_attempt(r) for r in rows)

    def _row_to_attempt(self, row: sqlite3.Row) -> PageAttempt:
        return PageAttempt(
            attempt_id=row["attempt_id"],
            job_id=row["job_id"],
            document_id=row["document_id"],
            page_id=row["page_id"],
            worker_id=row["worker_id"],
            ordinal=row["ordinal"],
            job_run_epoch=row["job_run_epoch"],
            input_hash=row["input_hash"],
            status=AttemptStatus(row["status"]),
            error=row["error"],
            started_at=row["started_at"],
            finished_at=row["finished_at"],
        )

    # -- manifests (immutable, atomic publish) ----------------------------
    def publish_manifest(
        self, job_id: str, worker_id: str, manifest: Manifest
    ) -> PublishOutcome:
        with self._lock:
            job = self.get_job(job_id)
            if job is not None and job.status == JobStatus.CANCELLED:
                return PublishOutcome(status="CANCELLED")
            if not self._holds_lease(job, worker_id):
                return PublishOutcome(status="LEASE_LOST")

            existing = self.get_manifest(manifest.document_id, manifest.manifest_version)
            if existing is not None:
                # Idempotent: an identical manifest already exists (crash/takeover
                # recovery or a concurrent winner). Adopt it, do not duplicate.
                if existing.manifest_hash != manifest.manifest_hash:
                    raise ArtifactConflict(
                        f"document {manifest.document_id} already has a different "
                        f"{manifest.manifest_version} manifest"
                    )
                status = "ADOPTED"
            else:
                try:
                    self._conn.execute(
                        """INSERT INTO manifests
                           (manifest_id, document_id, manifest_version, manifest_hash,
                            content_json, published_at)
                           VALUES (?, ?, ?, ?, ?, ?)""",
                        (
                            manifest.manifest_id,
                            manifest.document_id,
                            manifest.manifest_version,
                            manifest.manifest_hash,
                            self._manifest_json(manifest),
                            manifest.published_at,
                        ),
                    )
                    for entry in manifest.page_entries:
                        self._write_manifest_page(
                            manifest.manifest_id,
                            entry["pageId"],
                            entry["pageIndex"],
                            entry["contentHash"],
                        )
                except BaseException:
                    # A crash mid-publish must leave no partial manifest behind.
                    self._conn.rollback()
                    raise
                status = "PUBLISHED"

            # Finalize the job under the same lock, fenced by the lease. If the
            # job state moved out from under us, roll the whole publish back.
            cur = self._conn.execute(
                """UPDATE jobs SET status = ?, lease_expires_at = NULL, error = NULL, updated_at = ?
                   WHERE job_id = ? AND worker_id = ? AND status = ?""",
                (
                    str(JobStatus.SUCCEEDED),
                    manifest.published_at,
                    job_id,
                    worker_id,
                    str(JobStatus.RUNNING),
                ),
            )
            if cur.rowcount == 0 and status == "PUBLISHED":
                self._conn.rollback()
                current = self.get_job(job_id)
                if current is not None and current.status == JobStatus.CANCELLED:
                    return PublishOutcome(status="CANCELLED")
                return PublishOutcome(status="LEASE_LOST")
            self._conn.commit()
            return PublishOutcome(status=status, manifest=manifest)

    def _write_manifest_page(
        self, manifest_id: str, page_id: str, page_index: int, content_hash: str
    ) -> None:
        """Write one page-index row. Seam for crash-injection tests."""
        self._conn.execute(
            "INSERT INTO manifest_pages (manifest_id, page_id, page_index, content_hash) VALUES (?, ?, ?, ?)",
            (manifest_id, page_id, page_index, content_hash),
        )

    def get_manifest(
        self, document_id: str, manifest_version: str | None = None
    ) -> Manifest | None:
        with self._lock:
            if manifest_version is None:
                row = self._conn.execute(
                    "SELECT * FROM manifests WHERE document_id = ? ORDER BY published_at DESC, manifest_version DESC LIMIT 1",
                    (document_id,),
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM manifests WHERE document_id = ? AND manifest_version = ?",
                    (document_id, manifest_version),
                ).fetchone()
            if row is None:
                return None
            content = json.loads(row["content_json"])
            return Manifest(
                manifest_id=row["manifest_id"],
                document_id=row["document_id"],
                manifest_version=row["manifest_version"],
                redaction_version=content["redactionVersion"],
                page_entries=tuple(content["pageEntries"]),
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
                "pageEntries": list(manifest.page_entries),
                "outline": list(manifest.outline),
                "readingOrder": list(manifest.reading_order),
                "pendingAltText": list(manifest.pending_alt_text),
            }
        )


def _artifact_content(artifact: PageArtifact) -> dict:
    return {
        "blocks": [
            {"blockId": b.block_id, "kind": b.kind, "text": b.text, "level": b.level}
            for b in artifact.blocks
        ],
        "requiresAltText": artifact.requires_alt_text,
        "redactionVersion": artifact.redaction_version,
        "sourceHash": artifact.source_hash,
        "matchedTypes": list(artifact.matched_types),
    }


def _new_attempt_id() -> str:
    import uuid

    return "att-" + uuid.uuid4().hex
