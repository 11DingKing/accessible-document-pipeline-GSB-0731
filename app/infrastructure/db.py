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
    page_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    document_id TEXT NOT NULL,
    order_index INTEGER NOT NULL,
    title TEXT,
    blocks_json TEXT NOT NULL,
    missing_alt_text_json TEXT NOT NULL,
    redaction_version TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    storage_key TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS manifests (
    job_id TEXT PRIMARY KEY,
    document_id TEXT NOT NULL,
    manifest_hash TEXT NOT NULL,
    storage_key TEXT NOT NULL,
    redaction_version TEXT NOT NULL,
    document_title TEXT,
    pages_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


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
        self._conn.executescript(SCHEMA)

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    @property
    def connection(self) -> sqlite3.Connection:
        return self._conn

    def execute(self, sql: str, params: tuple = ()) -> sqlite3.Cursor:
        with self._lock:
            return self._conn.execute(sql, params)

    def close(self) -> None:
        with self._lock:
            self._conn.close()
