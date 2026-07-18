"""SQLite connection helpers, schema, and migrations."""

from __future__ import annotations

import sqlite3
import uuid
from pathlib import Path
from typing import Union

PathLike = Union[str, Path]

# Default priority for new jobs and migrated rows (higher = claimed sooner).
DEFAULT_PRIORITY = 0

# Size limits (#11)
MAX_PAYLOAD_BYTES = 256 * 1024
MAX_RESULT_BYTES = 256 * 1024
MAX_KEY_LENGTH = 512
MAX_LIST_LIMIT = 10000

# Upper bounds (#13)
MAX_RETRIES = 1000
MAX_TIMEOUT_SECONDS = 86400
MIN_STALE_AFTER = 0.1

# Create table only. Indexes are applied after migrations so older DBs that
# lack new columns do not fail during CREATE INDEX.
TABLE_SQL = """
CREATE TABLE IF NOT EXISTS jobs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    job_key         TEXT    NOT NULL,
    job_type        TEXT    NOT NULL,
    payload         TEXT    NOT NULL DEFAULT '{}',
    status          TEXT    NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending','running','succeeded','failed','cancelled')),
    priority        INTEGER NOT NULL DEFAULT 0,
    attempts        INTEGER NOT NULL DEFAULT 0,
    max_retries     INTEGER NOT NULL DEFAULT 3,
    timeout_seconds REAL    NOT NULL DEFAULT 60.0,
    result          TEXT,
    error           TEXT,
    worker_id       TEXT,
    claim_token     TEXT,
    claimed_at      TEXT,
    heartbeat_at    TEXT,
    created_at      TEXT    NOT NULL,
    updated_at      TEXT    NOT NULL,
    available_at    TEXT    NOT NULL
);
"""

INDEXES_SQL = """
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_key
    ON jobs (job_key);

CREATE INDEX IF NOT EXISTS idx_jobs_claim
    ON jobs (available_at, priority DESC, id ASC)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_jobs_status
    ON jobs (status);

CREATE INDEX IF NOT EXISTS idx_jobs_running
    ON jobs (status, heartbeat_at, claimed_at)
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


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table,),
    ).fetchone()
    return row is not None


def _migrate(conn: sqlite3.Connection) -> None:
    """
    Upgrade older queueue databases in place without dropping jobs.

    Migrations are additive and idempotent:
    - job_key (unique) for pre-key schemas
    - priority (default 0) for pre-priority schemas
    - claim index rebuilt for priority-aware ordering
    - claim_token / heartbeat_at for crash recovery fencing
    """
    if not _table_exists(conn, "jobs"):
        return

    cols = _table_columns(conn, "jobs")

    # --- job_key ---
    if "job_key" not in cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN job_key TEXT")
        cols = _table_columns(conn, "jobs")

    # Backfill any null/empty keys.
    if "job_key" in cols:
        rows = conn.execute(
            "SELECT id FROM jobs WHERE job_key IS NULL OR job_key = ''"
        ).fetchall()
        for row in rows:
            job_id = row["id"] if isinstance(row, sqlite3.Row) else row[0]
            conn.execute(
                "UPDATE jobs SET job_key = ? WHERE id = ?",
                (f"migrated-{job_id}-{uuid.uuid4().hex[:12]}", job_id),
            )

    # --- priority ---
    if "priority" not in cols:
        # SQLite fills existing rows with the DEFAULT value — jobs are preserved.
        conn.execute(
            f"ALTER TABLE jobs ADD COLUMN priority INTEGER NOT NULL "
            f"DEFAULT {int(DEFAULT_PRIORITY)}"
        )
        cols = _table_columns(conn, "jobs")

    conn.execute(
        f"UPDATE jobs SET priority = {int(DEFAULT_PRIORITY)} WHERE priority IS NULL"
    )

    # --- claim fencing / crash recovery ---
    if "claim_token" not in cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN claim_token TEXT")
        cols = _table_columns(conn, "jobs")
    if "heartbeat_at" not in cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN heartbeat_at TEXT")
        cols = _table_columns(conn, "jobs")


def _ensure_indexes(conn: sqlite3.Connection) -> None:
    """Create indexes after columns are known to exist (idempotent).

    Recreates ``idx_jobs_claim`` only when the stored definition lacks
    ``available_at`` so upgrades pick up the claim filter (#21) without
    dropping on every open.
    """
    if not _table_exists(conn, "jobs"):
        return
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_jobs_claim'"
    ).fetchone()
    if row is not None:
        sql = row["sql"] if isinstance(row, sqlite3.Row) else row[0]
        if sql is None or "available_at" not in sql:
            conn.execute("DROP INDEX IF EXISTS idx_jobs_claim")
    conn.executescript(INDEXES_SQL)


def init_db(conn: sqlite3.Connection) -> None:
    """
    Create schema if needed, migrate existing DBs, then ensure indexes.

    Order matters: indexes that reference *priority* / *job_key* must run
    only after migrations have added those columns on legacy databases.
    """
    conn.executescript(TABLE_SQL)
    _migrate(conn)
    _ensure_indexes(conn)
