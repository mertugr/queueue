"""Tests for job priority, claim order, and priority migration."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from queueue.db import DEFAULT_PRIORITY, connect, init_db
from queueue.models import JobStatus
from queueue.queue import JobQueue


def test_default_priority(queue: JobQueue):
    job = queue.enqueue("echo", {})
    assert job.priority == DEFAULT_PRIORITY
    assert job.priority == 0


def test_enqueue_with_priority(queue: JobQueue):
    job = queue.enqueue("echo", {}, priority=10)
    assert job.priority == 10
    fetched = queue.get(job.id)
    assert fetched is not None
    assert fetched.priority == 10


def test_claim_higher_priority_first(queue: JobQueue):
    low = queue.enqueue("echo", {"p": "low"}, key="low", priority=1)
    mid = queue.enqueue("echo", {"p": "mid"}, key="mid", priority=5)
    high = queue.enqueue("echo", {"p": "high"}, key="high", priority=10)

    # Enqueued low → mid → high, but claim order must be high → mid → low
    c1 = queue.claim("w")
    c2 = queue.claim("w")
    c3 = queue.claim("w")
    assert c1 is not None and c1.id == high.id
    assert c2 is not None and c2.id == mid.id
    assert c3 is not None and c3.id == low.id


def test_claim_fifo_within_same_priority(queue: JobQueue):
    a = queue.enqueue("echo", {}, key="a", priority=3)
    b = queue.enqueue("echo", {}, key="b", priority=3)
    c = queue.enqueue("echo", {}, key="c", priority=3)
    assert [queue.claim("w").id for _ in range(3)] == [a.id, b.id, c.id]


def test_negative_priority(queue: JobQueue):
    background = queue.enqueue("echo", {}, key="bg", priority=-10)
    normal = queue.enqueue("echo", {}, key="n", priority=0)
    c1 = queue.claim("w")
    c2 = queue.claim("w")
    assert c1.id == normal.id
    assert c2.id == background.id


def test_priority_must_be_int(queue: JobQueue):
    with pytest.raises(ValueError, match="priority"):
        queue.enqueue("echo", {}, priority="high")  # type: ignore[arg-type]


def test_delayed_high_priority_not_claimed_early(queue: JobQueue):
    high_later = queue.enqueue(
        "echo", {}, key="later", priority=100, delay_seconds=3600
    )
    low_now = queue.enqueue("echo", {}, key="now", priority=0)
    claimed = queue.claim("w")
    assert claimed is not None
    assert claimed.id == low_now.id
    assert queue.claim("w") is None
    assert queue.get(high_later.id).status == JobStatus.PENDING


def test_migration_adds_priority_without_losing_jobs(tmp_path):
    """
    Simulate a pre-priority database (with job_key), open JobQueue, and verify
    existing rows survive with default priority and remain claimable.
    """
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE jobs (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            job_key         TEXT    NOT NULL,
            job_type        TEXT    NOT NULL,
            payload         TEXT    NOT NULL DEFAULT '{}',
            status          TEXT    NOT NULL DEFAULT 'pending',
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
        CREATE UNIQUE INDEX idx_jobs_key ON jobs (job_key);
        """
    )
    # Seed two pending jobs (no priority column).
    conn.execute(
        """
        INSERT INTO jobs (
            job_key, job_type, payload, status, attempts, max_retries,
            timeout_seconds, created_at, updated_at, available_at
        ) VALUES
            ('legacy-1', 'echo', '{"n":1}', 'pending', 0, 3, 60,
             '2020-01-01T00:00:00.000000Z', '2020-01-01T00:00:00.000000Z',
             '2020-01-01T00:00:00.000000Z'),
            ('legacy-2', 'echo', '{"n":2}', 'pending', 0, 3, 60,
             '2020-01-01T00:00:01.000000Z', '2020-01-01T00:00:01.000000Z',
             '2020-01-01T00:00:01.000000Z')
        """
    )
    conn.commit()
    conn.close()

    # Opening JobQueue runs init_db → migration.
    with JobQueue(db_path) as q:
        assert q.count() == 2
        j1 = q.get_by_key("legacy-1")
        j2 = q.get_by_key("legacy-2")
        assert j1 is not None and j2 is not None
        assert j1.priority == DEFAULT_PRIORITY
        assert j2.priority == DEFAULT_PRIORITY
        assert j1.payload == {"n": 1}
        assert j2.payload == {"n": 2}
        # Claimable in original FIFO order (same default priority).
        c1 = q.claim("w")
        c2 = q.claim("w")
        assert c1 is not None and c1.key == "legacy-1"
        assert c2 is not None and c2.key == "legacy-2"

    # Column exists on disk.
    conn = sqlite3.connect(str(db_path))
    cols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)").fetchall()}
    conn.close()
    assert "priority" in cols


def test_migration_from_original_schema_without_key(tmp_path):
    """Upgrade the original (pre-key, pre-priority) table without data loss."""
    db_path = tmp_path / "v0.db"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE jobs (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            job_type        TEXT    NOT NULL,
            payload         TEXT    NOT NULL DEFAULT '{}',
            status          TEXT    NOT NULL DEFAULT 'pending',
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
        INSERT INTO jobs (
            job_type, payload, status, attempts, max_retries, timeout_seconds,
            created_at, updated_at, available_at
        ) VALUES (
            'echo', '{"old":true}', 'pending', 0, 1, 30,
            '2020-01-01T00:00:00.000000Z', '2020-01-01T00:00:00.000000Z',
            '2020-01-01T00:00:00.000000Z'
        );
        """
    )
    conn.commit()
    conn.close()

    with JobQueue(db_path) as q:
        assert q.count() == 1
        jobs = q.list_jobs()
        assert len(jobs) == 1
        job = jobs[0]
        assert job.job_type == "echo"
        assert job.payload == {"old": True}
        assert job.key  # migrated key assigned
        assert job.priority == DEFAULT_PRIORITY
        claimed = q.claim("migrated-worker")
        assert claimed is not None
        assert claimed.id == job.id


def test_idempotent_reopen_after_migration(tmp_path):
    db_path = tmp_path / "twice.db"
    with JobQueue(db_path) as q:
        q.enqueue("echo", {}, key="k1", priority=7)
    # Re-open applies migrations again safely.
    with JobQueue(db_path) as q:
        job = q.get_by_key("k1")
        assert job is not None
        assert job.priority == 7
        assert q.count() == 1


def test_cli_priority(db_path, capsys):
    from queueue.cli import main

    db = str(db_path)
    assert (
        main(
            [
                "--db",
                db,
                "submit",
                "echo",
                "-k",
                "p1",
                "--priority",
                "9",
                "-p",
                "{}",
            ]
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "priority=9" in out
    main(["--db", db, "list"])
    listed = capsys.readouterr().out
    assert "prio=9" in listed

    with JobQueue(db) as q:
        assert q.get_by_key("p1").priority == 9
