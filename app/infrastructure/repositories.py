from __future__ import annotations

import json
import sqlite3
from typing import Any

from .db import Database


class SQLiteJobRepository:
    def __init__(self, db: Database) -> None:
        self.db = db

    def create_job(self, job: dict[str, Any]) -> None:
        self.db.execute(
            """
            INSERT INTO jobs (job_id, document_id, status, redaction_version,
                              target_redaction_version, cancel_requested, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job["job_id"],
                job["document_id"],
                job["status"],
                job["redaction_version"],
                job.get("target_redaction_version"),
                1 if job.get("cancel_requested") else 0,
                job["created_at"],
                job["updated_at"],
            ),
        )

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        row = self.db.execute(
            "SELECT * FROM jobs WHERE job_id = ?", (job_id,)
        ).fetchone()
        return _job_row(row) if row else None

    def get_job_by_document(self, document_id: str) -> dict[str, Any] | None:
        row = self.db.execute(
            "SELECT * FROM jobs WHERE document_id = ?", (document_id,)
        ).fetchone()
        return _job_row(row) if row else None

    def update_job_status(
        self,
        job_id: str,
        status: str,
        updated_at: str,
        *,
        cancel_requested: bool | None = None,
    ) -> None:
        if cancel_requested is None:
            self.db.execute(
                "UPDATE jobs SET status = ?, updated_at = ? WHERE job_id = ?",
                (status, updated_at, job_id),
            )
        else:
            self.db.execute(
                "UPDATE jobs SET status = ?, cancel_requested = ?, updated_at = ? WHERE job_id = ?",
                (status, 1 if cancel_requested else 0, updated_at, job_id),
            )

    def request_cancel(self, job_id: str, updated_at: str) -> bool:
        cur = self.db.execute(
            """
            UPDATE jobs SET cancel_requested = 1, updated_at = ?
            WHERE job_id = ? AND status NOT IN ('COMPLETED', 'CANCELLED')
            """,
            (updated_at, job_id),
        )
        return cur.rowcount > 0

    def list_pages(self, job_id: str) -> list[dict[str, Any]]:
        rows = self.db.execute(
            "SELECT * FROM pages WHERE job_id = ? ORDER BY order_index ASC", (job_id,)
        ).fetchall()
        return [_page_row(r) for r in rows]

    def create_pages(self, job_id: str, pages: list[dict[str, Any]]) -> None:
        for p in pages:
            self.db.execute(
                """
                INSERT INTO pages (page_id, job_id, document_id, kind, order_index,
                                   status, attempt_count, claim_count, current_attempt_id,
                                   lease_owner, lease_expires_at,
                                   artifact_hash, error, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 0, NULL, ?, ?, ?, ?, ?)
                """,
                (
                    p["page_id"],
                    job_id,
                    p["document_id"],
                    p["kind"],
                    p["order_index"],
                    p["status"],
                    p.get("attempt_count", 0),
                    p.get("lease_owner"),
                    p.get("lease_expires_at"),
                    p.get("artifact_hash"),
                    p.get("error"),
                    p["updated_at"],
                ),
            )

    def get_page(self, job_id: str, page_id: str) -> dict[str, Any] | None:
        row = self.db.execute(
            "SELECT * FROM pages WHERE job_id = ? AND page_id = ?", (job_id, page_id)
        ).fetchone()
        return _page_row(row) if row else None

    def update_page(
        self,
        job_id: str,
        page_id: str,
        fields: dict[str, Any],
        *,
        expect_owner: str | None = None,
        expect_attempt_id: str | None = None,
    ) -> bool:
        allowed = {
            "status",
            "attempt_count",
            "lease_owner",
            "lease_expires_at",
            "artifact_hash",
            "current_attempt_id",
            "error",
            "updated_at",
        }
        sets: list[str] = []
        params: list[Any] = []
        for k, v in fields.items():
            if k not in allowed:
                continue
            sets.append(f"{k} = ?")
            params.append(v)
        if not sets:
            return True
        sql = f"UPDATE pages SET {', '.join(sets)} WHERE job_id = ? AND page_id = ?"
        params.extend([job_id, page_id])
        if expect_owner is not None:
            sql += " AND lease_owner = ?"
            params.append(expect_owner)
        if expect_attempt_id is not None:
            sql += " AND current_attempt_id = ?"
            params.append(expect_attempt_id)
        cur = self.db.execute(sql, tuple(params))
        return cur.rowcount > 0

    def claim_next_page(
        self,
        job_id: str,
        worker_id: str,
        now_iso: str,
        lease_expires_iso: str,
    ) -> dict[str, Any] | None:
        with self.db.lock:
            conn = self.db.connection
            conn.execute("BEGIN IMMEDIATE")
            try:
                job = conn.execute(
                    "SELECT target_redaction_version FROM jobs WHERE job_id = ?",
                    (job_id,),
                ).fetchone()
                target_version = job["target_redaction_version"] if job else None

                row = conn.execute(
                    """
                    SELECT * FROM pages
                    WHERE job_id = ?
                      AND (status = 'PENDING'
                           OR (status = 'PROCESSING'
                               AND (lease_expires_at IS NULL OR lease_expires_at < ?)))
                    ORDER BY order_index ASC
                    LIMIT 1
                    """,
                    (job_id, now_iso),
                ).fetchone()
                if row is None:
                    conn.execute("COMMIT")
                    return None

                page_id = row["page_id"]
                attempt_number = int(row["claim_count"] or 0) + 1
                attempt_id = f"{page_id}-attempt-{attempt_number}"

                conn.execute(
                    """
                    UPDATE page_attempts
                    SET status = 'SUPERSEDED', finished_at = ?
                    WHERE job_id = ? AND page_id = ? AND status = 'STARTED'
                    """,
                    (now_iso, job_id, page_id),
                )

                conn.execute(
                    """
                    INSERT INTO page_attempts
                        (attempt_id, job_id, page_id, worker_id, attempt_number,
                         redaction_version, input_hash, status, content_hash, error,
                         started_at, finished_at)
                    VALUES (?, ?, ?, ?, ?, ?, NULL, 'STARTED', NULL, NULL, ?, NULL)
                    """,
                    (
                        attempt_id,
                        job_id,
                        page_id,
                        worker_id,
                        attempt_number,
                        target_version,
                        now_iso,
                    ),
                )

                cur = conn.execute(
                    """
                    UPDATE pages
                    SET status = 'PROCESSING',
                        lease_owner = ?,
                        lease_expires_at = ?,
                        claim_count = ?,
                        current_attempt_id = ?,
                        attempt_count = 0,
                        error = NULL,
                        updated_at = ?
                    WHERE job_id = ? AND page_id = ?
                      AND (status = 'PENDING'
                           OR (status = 'PROCESSING'
                               AND (lease_expires_at IS NULL OR lease_expires_at < ?)))
                    """,
                    (
                        worker_id,
                        lease_expires_iso,
                        attempt_number,
                        attempt_id,
                        now_iso,
                        job_id,
                        page_id,
                        now_iso,
                    ),
                )
                if cur.rowcount == 0:
                    conn.execute("ROLLBACK")
                    return None
                conn.execute("COMMIT")
                updated = self.get_page(job_id, page_id)
                return updated
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def begin_upgrade(
        self,
        job_id: str,
        target_version: str,
        rerun_page_ids: list[str],
        now_iso: str,
    ) -> None:
        rerun_set = set(rerun_page_ids)
        with self.db.lock:
            conn = self.db.connection
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'PROCESSING', target_redaction_version = ?,
                        redaction_version = ?, updated_at = ?
                    WHERE job_id = ?
                    """,
                    (target_version, target_version, now_iso, job_id),
                )
                pages = conn.execute(
                    "SELECT page_id FROM pages WHERE job_id = ?", (job_id,)
                ).fetchall()
                for r in pages:
                    pid = r["page_id"]
                    if pid in rerun_set:
                        conn.execute(
                            """
                            UPDATE pages
                            SET status = 'PENDING', artifact_hash = NULL,
                                lease_owner = NULL, lease_expires_at = NULL,
                                error = NULL, updated_at = ?
                            WHERE job_id = ? AND page_id = ?
                            """,
                            (now_iso, job_id, pid),
                        )
                    else:
                        conn.execute(
                            """
                            UPDATE pages
                            SET status = 'COMPLETED', lease_owner = NULL,
                                lease_expires_at = NULL, error = NULL, updated_at = ?
                            WHERE job_id = ? AND page_id = ?
                            """,
                            (now_iso, job_id, pid),
                        )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def record_attempt_input(
        self,
        job_id: str,
        page_id: str,
        attempt_id: str,
        input_hash: str,
        redaction_version: str | None = None,
    ) -> None:
        if redaction_version is not None:
            self.db.execute(
                """
                UPDATE page_attempts SET input_hash = ?, redaction_version = ?
                WHERE job_id = ? AND page_id = ? AND attempt_id = ?
                """,
                (input_hash, redaction_version, job_id, page_id, attempt_id),
            )
        else:
            self.db.execute(
                """
                UPDATE page_attempts SET input_hash = ?
                WHERE job_id = ? AND page_id = ? AND attempt_id = ?
                """,
                (input_hash, job_id, page_id, attempt_id),
            )

    def complete_attempt(
        self,
        job_id: str,
        page_id: str,
        attempt_id: str,
        *,
        status: str,
        content_hash: str | None,
        error: str | None,
        finished_at: str,
        redaction_version: str | None = None,
    ) -> None:
        if redaction_version is not None:
            self.db.execute(
                """
                UPDATE page_attempts
                SET status = ?, content_hash = ?, error = ?, finished_at = ?,
                    redaction_version = COALESCE(?, redaction_version)
                WHERE job_id = ? AND page_id = ? AND attempt_id = ?
                """,
                (
                    status,
                    content_hash,
                    error,
                    finished_at,
                    redaction_version,
                    job_id,
                    page_id,
                    attempt_id,
                ),
            )
        else:
            self.db.execute(
                """
                UPDATE page_attempts
                SET status = ?, content_hash = ?, error = ?, finished_at = ?
                WHERE job_id = ? AND page_id = ? AND attempt_id = ?
                """,
                (status, content_hash, error, finished_at, job_id, page_id, attempt_id),
            )

    def list_attempts(self, job_id: str, page_id: str) -> list[dict[str, Any]]:
        rows = self.db.execute(
            """
            SELECT * FROM page_attempts
            WHERE job_id = ? AND page_id = ?
            ORDER BY attempt_number ASC
            """,
            (job_id, page_id),
        ).fetchall()
        return [_attempt_row(r) for r in rows]

    def renew_page_lease(
        self, job_id: str, page_id: str, worker_id: str, lease_expires_iso: str
    ) -> bool:
        cur = self.db.execute(
            """
            UPDATE pages SET lease_expires_at = ?
            WHERE job_id = ? AND page_id = ? AND lease_owner = ? AND status = 'PROCESSING'
            """,
            (lease_expires_iso, job_id, page_id, worker_id),
        )
        return cur.rowcount > 0

    def release_page_lease(self, job_id: str, page_id: str, worker_id: str) -> None:
        self.db.execute(
            """
            UPDATE pages SET lease_owner = NULL, lease_expires_at = NULL
            WHERE job_id = ? AND page_id = ? AND lease_owner = ?
            """,
            (job_id, page_id, worker_id),
        )

    def count_pages_by_status(self, job_id: str) -> dict[str, int]:
        rows = self.db.execute(
            "SELECT status, COUNT(*) AS c FROM pages WHERE job_id = ? GROUP BY status",
            (job_id,),
        ).fetchall()
        return {r["status"]: r["c"] for r in rows}

    def save_artifact(self, artifact: dict[str, Any]) -> None:
        self.db.execute(
            """
            INSERT OR IGNORE INTO artifacts
                (page_id, redaction_version, job_id, document_id, order_index, title,
                 blocks_json, raw_blocks_json, matched_types_json, input_hash,
                 missing_alt_text_json, content_hash, storage_key)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                artifact["page_id"],
                artifact["redaction_version"],
                artifact["job_id"],
                artifact["document_id"],
                artifact["order_index"],
                artifact["title"],
                artifact["blocks_json"],
                artifact.get("raw_blocks_json", "[]"),
                artifact.get("matched_types_json", "[]"),
                artifact.get("input_hash", ""),
                artifact["missing_alt_text_json"],
                artifact["content_hash"],
                artifact["storage_key"],
            ),
        )

    def complete_page(
        self,
        job_id: str,
        page_id: str,
        artifact: dict[str, Any],
        *,
        owner: str,
        attempt_id: str,
        completed_at: str,
    ) -> bool:
        with self.db.lock:
            conn = self.db.connection
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    """
                    SELECT lease_owner, current_attempt_id, status
                    FROM pages WHERE job_id = ? AND page_id = ?
                    """,
                    (job_id, page_id),
                ).fetchone()
                if row is None:
                    conn.execute("ROLLBACK")
                    return False
                if row["lease_owner"] != owner or row["current_attempt_id"] != attempt_id:
                    conn.execute("ROLLBACK")
                    return False

                conn.execute(
                    """
                    INSERT OR IGNORE INTO artifacts
                        (page_id, redaction_version, job_id, document_id, order_index,
                         title, blocks_json, raw_blocks_json, matched_types_json,
                         input_hash, missing_alt_text_json, content_hash, storage_key)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        artifact["page_id"],
                        artifact["redaction_version"],
                        artifact["job_id"],
                        artifact["document_id"],
                        artifact["order_index"],
                        artifact["title"],
                        artifact["blocks_json"],
                        artifact.get("raw_blocks_json", "[]"),
                        artifact.get("matched_types_json", "[]"),
                        artifact.get("input_hash", ""),
                        artifact["missing_alt_text_json"],
                        artifact["content_hash"],
                        artifact["storage_key"],
                    ),
                )
                cur = conn.execute(
                    """
                    UPDATE pages
                    SET status = 'COMPLETED', artifact_hash = ?, error = NULL,
                        lease_owner = NULL, lease_expires_at = NULL, updated_at = ?
                    WHERE job_id = ? AND page_id = ?
                      AND lease_owner = ? AND current_attempt_id = ?
                    """,
                    (
                        artifact["content_hash"],
                        completed_at,
                        job_id,
                        page_id,
                        owner,
                        attempt_id,
                    ),
                )
                if cur.rowcount == 0:
                    conn.execute("ROLLBACK")
                    return False
                conn.execute("COMMIT")
                return True
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def get_artifact(
        self, page_id: str, redaction_version: str
    ) -> dict[str, Any] | None:
        row = self.db.execute(
            "SELECT * FROM artifacts WHERE page_id = ? AND redaction_version = ?",
            (page_id, redaction_version),
        ).fetchone()
        return _artifact_row(row) if row else None

    def list_artifacts(
        self, job_id: str, redaction_version: str | None = None
    ) -> list[dict[str, Any]]:
        if redaction_version is not None:
            rows = self.db.execute(
                """
                SELECT * FROM artifacts
                WHERE job_id = ? AND redaction_version = ?
                ORDER BY order_index ASC
                """,
                (job_id, redaction_version),
            ).fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM artifacts WHERE job_id = ? ORDER BY order_index ASC",
                (job_id,),
            ).fetchall()
        return [_artifact_row(r) for r in rows]

    def publish_manifest(self, manifest: dict[str, Any]) -> bool:
        with self.db.lock:
            conn = self.db.connection
            conn.execute("BEGIN IMMEDIATE")
            try:
                job_row = conn.execute(
                    "SELECT cancel_requested, status FROM jobs WHERE job_id = ?",
                    (manifest["job_id"],),
                ).fetchone()
                if job_row is None:
                    conn.execute("ROLLBACK")
                    return False
                if job_row["cancel_requested"]:
                    conn.execute("ROLLBACK")
                    return False

                existing = conn.execute(
                    "SELECT job_id FROM manifests WHERE job_id = ? AND redaction_version = ?",
                    (manifest["job_id"], manifest["redaction_version"]),
                ).fetchone()
                if existing is not None:
                    conn.execute("COMMIT")
                    return False
                conn.execute(
                    """
                    INSERT INTO manifests
                        (job_id, redaction_version, document_id, manifest_version,
                         manifest_hash, storage_key, document_title,
                         pages_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        manifest["job_id"],
                        manifest["redaction_version"],
                        manifest["document_id"],
                        manifest["manifest_version"],
                        manifest["manifest_hash"],
                        manifest["storage_key"],
                        manifest["document_title"],
                        manifest["pages_json"],
                        manifest["created_at"],
                    ),
                )
                conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'COMPLETED', target_redaction_version = NULL,
                        redaction_version = ?, updated_at = ?
                    WHERE job_id = ? AND cancel_requested = 0
                    """,
                    (
                        manifest["redaction_version"],
                        manifest["created_at"],
                        manifest["job_id"],
                    ),
                )
                conn.execute("COMMIT")
                return True
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def get_manifest(
        self, job_id: str, redaction_version: str | None = None
    ) -> dict[str, Any] | None:
        if redaction_version is not None:
            row = self.db.execute(
                "SELECT * FROM manifests WHERE job_id = ? AND redaction_version = ?",
                (job_id, redaction_version),
            ).fetchone()
        else:
            row = self.db.execute(
                """
                SELECT * FROM manifests
                WHERE job_id = ?
                ORDER BY created_at DESC LIMIT 1
                """,
                (job_id,),
            ).fetchone()
        return _manifest_row(row) if row else None

    def list_manifests(self, job_id: str) -> list[dict[str, Any]]:
        rows = self.db.execute(
            "SELECT * FROM manifests WHERE job_id = ? ORDER BY created_at ASC",
            (job_id,),
        ).fetchall()
        return [_manifest_row(r) for r in rows]

    def list_unfinished_jobs(self) -> list[dict[str, Any]]:
        rows = self.db.execute(
            "SELECT * FROM jobs WHERE status IN ('QUEUED', 'PROCESSING')"
        ).fetchall()
        return [_job_row(r) for r in rows]

    def requeue_failed_pages(self, job_id: str, now_iso: str) -> int:
        cur = self.db.execute(
            """
            UPDATE pages
            SET status = 'PENDING', attempt_count = 0, lease_owner = NULL,
                lease_expires_at = NULL, error = NULL, updated_at = ?
            WHERE job_id = ? AND status = 'FAILED'
            """,
            (now_iso, job_id),
        )
        return cur.rowcount


def _job_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "job_id": row["job_id"],
        "document_id": row["document_id"],
        "status": row["status"],
        "redaction_version": row["redaction_version"],
        "target_redaction_version": row["target_redaction_version"],
        "cancel_requested": bool(row["cancel_requested"]),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _page_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "page_id": row["page_id"],
        "job_id": row["job_id"],
        "document_id": row["document_id"],
        "kind": row["kind"],
        "order_index": row["order_index"],
        "status": row["status"],
        "attempt_count": row["attempt_count"],
        "claim_count": row["claim_count"],
        "current_attempt_id": row["current_attempt_id"],
        "lease_owner": row["lease_owner"],
        "lease_expires_at": row["lease_expires_at"],
        "artifact_hash": row["artifact_hash"],
        "error": row["error"],
        "updated_at": row["updated_at"],
    }


def _attempt_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "attempt_id": row["attempt_id"],
        "job_id": row["job_id"],
        "page_id": row["page_id"],
        "worker_id": row["worker_id"],
        "attempt_number": row["attempt_number"],
        "redaction_version": row["redaction_version"],
        "input_hash": row["input_hash"],
        "status": row["status"],
        "content_hash": row["content_hash"],
        "error": row["error"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
    }


def _artifact_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "page_id": row["page_id"],
        "redaction_version": row["redaction_version"],
        "job_id": row["job_id"],
        "document_id": row["document_id"],
        "order_index": row["order_index"],
        "title": row["title"],
        "blocks_json": row["blocks_json"],
        "raw_blocks_json": row["raw_blocks_json"],
        "matched_types_json": row["matched_types_json"],
        "input_hash": row["input_hash"],
        "missing_alt_text_json": row["missing_alt_text_json"],
        "content_hash": row["content_hash"],
        "storage_key": row["storage_key"],
    }


def _manifest_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "job_id": row["job_id"],
        "redaction_version": row["redaction_version"],
        "document_id": row["document_id"],
        "manifest_version": row["manifest_version"],
        "manifest_hash": row["manifest_hash"],
        "storage_key": row["storage_key"],
        "document_title": row["document_title"],
        "pages": json.loads(row["pages_json"]),
        "created_at": row["created_at"],
    }
