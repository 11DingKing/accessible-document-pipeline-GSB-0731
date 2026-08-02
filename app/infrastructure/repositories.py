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
                              cancel_requested, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job["job_id"],
                job["document_id"],
                job["status"],
                job["redaction_version"],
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
                                   status, attempt_count, lease_owner, lease_expires_at,
                                   artifact_hash, error, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
    ) -> bool:
        allowed = {
            "status",
            "attempt_count",
            "lease_owner",
            "lease_expires_at",
            "artifact_hash",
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
                cur = conn.execute(
                    """
                    UPDATE pages
                    SET status = 'PROCESSING', lease_owner = ?, lease_expires_at = ?, updated_at = ?
                    WHERE job_id = ? AND page_id = ?
                      AND (status = 'PENDING'
                           OR (status = 'PROCESSING'
                               AND (lease_expires_at IS NULL OR lease_expires_at < ?)))
                    """,
                    (
                        worker_id,
                        lease_expires_iso,
                        now_iso,
                        job_id,
                        row["page_id"],
                        now_iso,
                    ),
                )
                if cur.rowcount == 0:
                    conn.execute("COMMIT")
                    return None
                conn.execute("COMMIT")
                updated = self.get_page(job_id, row["page_id"])
                return updated
            except Exception:
                conn.execute("ROLLBACK")
                raise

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
                (page_id, job_id, document_id, order_index, title, blocks_json,
                 missing_alt_text_json, redaction_version, content_hash, storage_key)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                artifact["page_id"],
                artifact["job_id"],
                artifact["document_id"],
                artifact["order_index"],
                artifact["title"],
                artifact["blocks_json"],
                artifact["missing_alt_text_json"],
                artifact["redaction_version"],
                artifact["content_hash"],
                artifact["storage_key"],
            ),
        )

    def get_artifact(self, page_id: str) -> dict[str, Any] | None:
        row = self.db.execute(
            "SELECT * FROM artifacts WHERE page_id = ?", (page_id,)
        ).fetchone()
        return _artifact_row(row) if row else None

    def list_artifacts(self, job_id: str) -> list[dict[str, Any]]:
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
                existing = conn.execute(
                    "SELECT job_id FROM manifests WHERE job_id = ?",
                    (manifest["job_id"],),
                ).fetchone()
                if existing is not None:
                    conn.execute("COMMIT")
                    return False
                conn.execute(
                    """
                    INSERT INTO manifests
                        (job_id, document_id, manifest_hash, storage_key,
                         redaction_version, document_title, pages_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        manifest["job_id"],
                        manifest["document_id"],
                        manifest["manifest_hash"],
                        manifest["storage_key"],
                        manifest["redaction_version"],
                        manifest["document_title"],
                        manifest["pages_json"],
                        manifest["created_at"],
                    ),
                )
                conn.execute(
                    "UPDATE jobs SET status = 'COMPLETED', updated_at = ? WHERE job_id = ?",
                    (manifest["created_at"], manifest["job_id"]),
                )
                conn.execute("COMMIT")
                return True
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def get_manifest(self, job_id: str) -> dict[str, Any] | None:
        row = self.db.execute(
            "SELECT * FROM manifests WHERE job_id = ?", (job_id,)
        ).fetchone()
        if row is None:
            return None
        return {
            "job_id": row["job_id"],
            "document_id": row["document_id"],
            "manifest_hash": row["manifest_hash"],
            "storage_key": row["storage_key"],
            "redaction_version": row["redaction_version"],
            "document_title": row["document_title"],
            "pages": json.loads(row["pages_json"]),
            "created_at": row["created_at"],
        }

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
        "lease_owner": row["lease_owner"],
        "lease_expires_at": row["lease_expires_at"],
        "artifact_hash": row["artifact_hash"],
        "error": row["error"],
        "updated_at": row["updated_at"],
    }


def _artifact_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "page_id": row["page_id"],
        "job_id": row["job_id"],
        "document_id": row["document_id"],
        "order_index": row["order_index"],
        "title": row["title"],
        "blocks_json": row["blocks_json"],
        "missing_alt_text_json": row["missing_alt_text_json"],
        "redaction_version": row["redaction_version"],
        "content_hash": row["content_hash"],
        "storage_key": row["storage_key"],
    }
