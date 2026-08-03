from __future__ import annotations

import sqlite3
import threading
from pathlib import Path


SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY,
    document_id TEXT UNIQUE NOT NULL,
    status TEXT NOT NULL,
    redaction_version TEXT NOT NULL,
    target_redaction_version TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pages (
    page_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    document_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    order_index INTEGER NOT NULL,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    claim_count INTEGER NOT NULL DEFAULT 0,
    current_attempt_id TEXT,
    lease_owner TEXT,
    lease_expires_at TEXT,
    artifact_hash TEXT,
    error TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (job_id, page_id)
);
CREATE INDEX IF NOT EXISTS idx_pages_claim ON pages(job_id, status, lease_expires_at);

CREATE TABLE IF NOT EXISTS page_attempts (
    attempt_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    page_id TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    attempt_number INTEGER NOT NULL,
    redaction_version TEXT,
    input_hash TEXT,
    status TEXT NOT NULL,
    content_hash TEXT,
    error TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    PRIMARY KEY (job_id, page_id, attempt_id)
);
CREATE INDEX IF NOT EXISTS idx_page_attempts_lookup ON page_attempts(job_id, page_id, attempt_number);

CREATE TABLE IF NOT EXISTS artifacts (
    page_id TEXT NOT NULL,
    redaction_version TEXT NOT NULL,
    job_id TEXT NOT NULL,
    document_id TEXT NOT NULL,
    order_index INTEGER NOT NULL,
    title TEXT,
    blocks_json TEXT NOT NULL,
    raw_blocks_json TEXT NOT NULL DEFAULT '[]',
    matched_types_json TEXT NOT NULL DEFAULT '[]',
    input_hash TEXT NOT NULL DEFAULT '',
    missing_alt_text_json TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    storage_key TEXT NOT NULL,
    PRIMARY KEY (page_id, redaction_version)
);
CREATE INDEX IF NOT EXISTS idx_artifacts_job ON artifacts(job_id, redaction_version);

CREATE TABLE IF NOT EXISTS manifests (
    job_id TEXT NOT NULL,
    redaction_version TEXT NOT NULL,
    document_id TEXT NOT NULL,
    manifest_version TEXT NOT NULL,
    manifest_hash TEXT NOT NULL,
    storage_key TEXT NOT NULL,
    document_title TEXT,
    pages_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (job_id, redaction_version)
);
CREATE INDEX IF NOT EXISTS idx_manifests_job ON manifests(job_id, redaction_version);
"""


def _column_names(conn: sqlite3.Connection, table: str) -> set[str]:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return {r[1] for r in rows}


def _migrate(conn: sqlite3.Connection) -> None:
    job_cols = _column_names(conn, "jobs")
    if "target_redaction_version" not in job_cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN target_redaction_version TEXT")

    attempt_cols = _column_names(conn, "page_attempts")
    if "redaction_version" not in attempt_cols:
        conn.execute("ALTER TABLE page_attempts ADD COLUMN redaction_version TEXT")


class _Result:
    __slots__ = ("_rows", "rowcount")

    def __init__(self, rows: list, rowcount: int) -> None:
        self._rows = rows
        self.rowcount = rowcount

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list:
        return self._rows


class Database:
    def __init__(self, path: str | Path = ":memory:") -> None:
        self._path = str(path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            self._path,
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._conn.execute("PRAGMA busy_timeout=5000;")
        self._conn.executescript(SCHEMA)
        _migrate(self._conn)

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    @property
    def connection(self) -> sqlite3.Connection:
        return self._conn

    def execute(self, sql: str, params: tuple = ()) -> _Result:
        with self._lock:
            cur = self._conn.execute(sql, params)
            stripped = sql.lstrip().upper()
            if stripped.startswith("SELECT") or "PRAGMA" in stripped:
                rows = cur.fetchall()
                return _Result(rows, cur.rowcount)
            return _Result([], cur.rowcount)

    def close(self) -> None:
        with self._lock:
            self._conn.close()
