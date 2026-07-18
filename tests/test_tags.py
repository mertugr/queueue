"""Tests for job tags: enqueue, filter, validation, and migration."""

from __future__ import annotations

import sqlite3

import pytest

from queueue.queue import JobQueue


def test_enqueue_with_tags_roundtrip(queue: JobQueue):
    job = queue.enqueue("echo", {"m": 1}, tags=["batch", "nightly"])
    assert job.tags == ["batch", "nightly"]
    fetched = queue.get(job.id)
    assert fetched is not None
    assert fetched.tags == ["batch", "nightly"]


def test_enqueue_without_tags_defaults_empty(queue: JobQueue):
    job = queue.enqueue("echo", {})
    assert job.tags == []
    assert queue.get(job.id).tags == []


def test_tags_normalized_strip_unique_order(queue: JobQueue):
    job = queue.enqueue(
        "echo",
        {},
        tags=["  alpha ", "beta", "alpha", "", "  ", "gamma"],
    )
    assert job.tags == ["alpha", "beta", "gamma"]


def test_list_jobs_filters_by_tag(queue: JobQueue):
    a = queue.enqueue("echo", {}, tags=["red", "blue"], key="a")
    b = queue.enqueue("echo", {}, tags=["blue"], key="b")
    c = queue.enqueue("echo", {}, tags=["green"], key="c")
    queue.enqueue("echo", {}, key="d")  # no tags

    red = queue.list_jobs(tag="red")
    assert [j.id for j in red] == [a.id]

    blue = queue.list_jobs(tag="blue")
    assert {j.id for j in blue} == {a.id, b.id}

    green = queue.list_jobs(tag="green")
    assert [j.id for j in green] == [c.id]

    missing = queue.list_jobs(tag="missing")
    assert missing == []


def test_list_jobs_tag_and_status(queue: JobQueue):
    job = queue.enqueue("echo", {}, tags=["x"], key="tagged")
    claimed = queue.claim("w")
    assert claimed is not None
    assert claimed.id == job.id
    queue.complete(job.id, "w", "ok", claim_token=claimed.claim_token)

    queue.enqueue("echo", {}, tags=["x"], key="pending-x")

    pending = queue.list_jobs(tag="x", status="pending")
    assert len(pending) == 1
    assert pending[0].key == "pending-x"

    all_x = queue.list_jobs(tag="x")
    assert len(all_x) == 2


def test_invalid_tag_rejected(queue: JobQueue):
    with pytest.raises(ValueError, match="invalid tag"):
        queue.enqueue("echo", {}, tags=["bad tag with spaces"])
    with pytest.raises(ValueError, match="invalid tag"):
        queue.enqueue("echo", {}, tags=["has/slash"])
    with pytest.raises(ValueError, match="invalid tag"):
        queue.enqueue("echo", {}, tags=["has.period"])
    with pytest.raises(ValueError, match="max length"):
        queue.enqueue("echo", {}, tags=["a" * 65])
    with pytest.raises(ValueError, match="at most 32"):
        queue.enqueue("echo", {}, tags=[f"t{i}" for i in range(33)])
    assert queue.count() == 0


def test_valid_tag_characters(queue: JobQueue):
    job = queue.enqueue(
        "echo",
        {},
        tags=["abc", "A1", "under_score", "dash-ok", "ns:name", "a:b-c_d"],
    )
    assert job.tags == ["abc", "A1", "under_score", "dash-ok", "ns:name", "a:b-c_d"]


def test_migration_old_db_without_tags_column(tmp_path):
    """Old DB missing tags column opens, migrates, and works."""
    db_path = tmp_path / "legacy_no_tags.db"
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    # Schema just before tags was added (has key, priority, claim fencing).
    conn.executescript(
        """
        CREATE TABLE jobs (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            job_key         TEXT    NOT NULL,
            job_type        TEXT    NOT NULL,
            payload         TEXT    NOT NULL DEFAULT '{}',
            status          TEXT    NOT NULL DEFAULT 'pending',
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
        CREATE UNIQUE INDEX idx_jobs_key ON jobs (job_key);
        """
    )
    conn.execute(
        """
        INSERT INTO jobs (
            job_key, job_type, payload, status, priority, attempts, max_retries,
            timeout_seconds, created_at, updated_at, available_at
        ) VALUES (
            'legacy-job', 'echo', '{"n":1}', 'pending', 0, 0, 3, 60.0,
            '2020-01-01T00:00:00.000000Z', '2020-01-01T00:00:00.000000Z',
            '2020-01-01T00:00:00.000000Z'
        )
        """
    )
    conn.commit()
    conn.close()

    with JobQueue(db_path) as q:
        assert q.count() == 1
        job = q.get_by_key("legacy-job")
        assert job is not None
        assert job.tags == []
        assert job.payload == {"n": 1}

        # New jobs can use tags after migration.
        tagged = q.enqueue("echo", {}, tags=["migrated"], key="new-tagged")
        assert tagged.tags == ["migrated"]
        found = q.list_jobs(tag="migrated")
        assert len(found) == 1
        assert found[0].id == tagged.id

        # Legacy job still claimable.
        claimed = q.claim("w")
        assert claimed is not None
        assert claimed.key == "legacy-job"
        assert claimed.tags == []

    # Column present on disk.
    conn = sqlite3.connect(str(db_path))
    cols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)").fetchall()}
    row = conn.execute(
        "SELECT tags FROM jobs WHERE job_key = 'legacy-job'"
    ).fetchone()
    conn.close()
    assert "tags" in cols
    assert row[0] in ("[]", None) or row[0] == "[]"


def test_list_jobs_empty_tag_rejected(queue: JobQueue):
    with pytest.raises(ValueError, match="non-empty"):
        queue.list_jobs(tag="")
    with pytest.raises(ValueError, match="non-empty"):
        queue.list_jobs(tag="   ")
