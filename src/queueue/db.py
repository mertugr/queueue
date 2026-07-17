"""SQLite connection helpers and schema."""

from __future__ import annotations

import sqlite3
import uuid
from pathlib import Path
from typing import Union

PathLike = Union[str, Path]

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    job_key         TEXT    NOT NULL,
    job_type        TEXT    NOT NULL,
    payload         TEXT    NOT NULL DEFAULT '{}',
    status          TEXT    NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending','running','succeeded','failed','cancelled')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    max_retries     INTEGER NOT NULL DEFAULT 3,
    timeout_seconds REAL    NOT NULL DEFAULT 60.0,
    result          TEXT,
    error           TEXT,
    worker_id       TEXT,
    claimed_at      TEXT,
    created_at      TEXT    NOT NULL,
    updated_at      TEXT    NOT NULL,
    available_at    TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_key
    ON jobs (job_key);

CREATE INDEX IF NOT EXISTS idx_jobs_claim
    ON jobs (status, available_at, id)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_jobs_status
    ON jobs (status);

CREATE INDEX IF NOT EXISTS idx_jobs_running
    ON jobs (status, claimed_at)
    WHERE status = 'running';
"""


def connect(db_path: PathLike) -> sqlite3.Connection:
    """Open a SQLite connection with queue-friendly pragmas."""
    path = Path(db_path)
    if path.parent and str(path.parent) not in ("", "."):
        path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(
        str(path),
        timeout=30.0,
        isolation_level=None,  # autocommit; we manage transactions explicitly
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return {r["name"] if isinstance(r, sqlite3.Row) else r[1] for r in rows}


def _migrate(conn: sqlite3.Connection) -> None:
    """Add job_key to pre-key schema databases and enforce uniqueness."""
    cols = _table_columns(conn, "jobs")
    if not cols:
        return
    if "job_key" not in cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN job_key TEXT")
        rows = conn.execute("SELECT id FROM jobs WHERE job_key IS NULL OR job_key = ''").fetchall()
        for row in rows:
            job_id = row["id"] if isinstance(row, sqlite3.Row) else row[0]
            conn.execute(
                "UPDATE jobs SET job_key = ? WHERE id = ?",
                (f"migrated-{job_id}-{uuid.uuid4().hex[:12]}", job_id),
            )
    # Ensure unique index exists (safe if already created by SCHEMA).
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_key ON jobs (job_key)"
    )


def init_db(conn: sqlite3.Connection) -> None:
    """Create schema if it does not exist and apply lightweight migrations."""
    conn.executescript(SCHEMA)
    _migrate(conn)
