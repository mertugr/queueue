"""Crash recovery: stale lease reclaim + claim-token fencing (no double complete)."""

from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

from queueue.handlers import register
from queueue.models import JobStatus
from queueue.queue import JobQueue
from queueue.worker import Worker


def _backdate_lease(queue: JobQueue, job_id: int, seconds_ago: float = 120.0) -> None:
    old = (datetime.now(timezone.utc) - timedelta(seconds=seconds_ago)).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )
    queue._conn.execute(
        "UPDATE jobs SET claimed_at = ?, heartbeat_at = ? WHERE id = ?",
        (old, old, job_id),
    )


def test_claim_assigns_token_and_heartbeat(queue: JobQueue):
    queue.enqueue("echo", {}, key="t1")
    claimed = queue.claim("w1")
    assert claimed is not None
    assert claimed.status == JobStatus.RUNNING
    assert claimed.claim_token
    assert claimed.heartbeat_at
    assert claimed.worker_id == "w1"


def test_stale_job_requeued_and_finished_by_another_worker(queue: JobQueue):
    """Dead worker leaves running job; recovery requeues; second worker completes once."""
    job = queue.enqueue("echo", {"message": "recover-me"}, key="crash-1", max_retries=2)
    dead = queue.claim("dead-worker")
    assert dead is not None
    dead_token = dead.claim_token
    assert dead_token

    _backdate_lease(queue, job.id, seconds_ago=60)
    ids = queue.requeue_stale(stale_after_seconds=5)
    assert ids == [job.id]

    recovered = queue.get(job.id)
    assert recovered is not None
    assert recovered.status == JobStatus.PENDING
    assert recovered.worker_id is None
    assert recovered.claim_token is None
    # crash does not burn a retry
    assert recovered.attempts == 0

    # Dead worker cannot complete after reclaim
    assert (
        queue.complete(job.id, "dead-worker", "late", claim_token=dead_token) is None
    )

    live = queue.claim("live-worker")
    assert live is not None
    assert live.id == job.id
    assert live.claim_token != dead_token
    assert live.claim_token is not None

    # Old token still useless against new claim
    assert (
        queue.complete(job.id, "live-worker", "nope", claim_token=dead_token) is None
    )
    assert (
        queue.complete(job.id, "dead-worker", "nope", claim_token=live.claim_token)
        is None
    )

    done = queue.complete(
        job.id, "live-worker", "ok-once", claim_token=live.claim_token
    )
    assert done is not None
    assert done.status == JobStatus.SUCCEEDED
    assert done.result == "ok-once"

    # Second complete is impossible
    assert (
        queue.complete(
            job.id, "live-worker", "again", claim_token=live.claim_token
        )
        is None
    )
    assert queue.count(JobStatus.SUCCEEDED) == 1


def test_heartbeat_prevents_live_job_from_being_stolen(queue: JobQueue):
    job = queue.enqueue("echo", {}, key="live")
    claimed = queue.claim("w")
    assert claimed is not None
    # Fresh heartbeat — not stale
    assert queue.heartbeat(job.id, "w", claim_token=claimed.claim_token) is True
    assert queue.requeue_stale(stale_after_seconds=5) == []
    assert queue.get(job.id).status == JobStatus.RUNNING


def test_heartbeat_false_after_reclaim(queue: JobQueue):
    job = queue.enqueue("echo", {}, key="hb")
    claimed = queue.claim("dead")
    assert claimed is not None
    token = claimed.claim_token
    _backdate_lease(queue, job.id, 90)
    assert queue.requeue_stale(stale_after_seconds=5) == [job.id]
    assert queue.heartbeat(job.id, "dead", claim_token=token) is False


def test_worker_recovers_stale_and_runs_exactly_once(db_path, tmp_path):
    """End-to-end: simulate crash mid-flight, living worker recovers and finishes once."""
    counter = tmp_path / "runs.txt"
    counter.write_text("")
    mods = ["tests.fixtures.process_handlers"]

    with JobQueue(db_path) as q:
        job = q.enqueue(
            "count_runs",
            {"n": 1, "counter_path": str(counter)},
            key="once",
            max_retries=2,
        )
        dead = q.claim("crashed")
        assert dead is not None
        _backdate_lease(q, job.id, 120)

    with Worker(
        db_path,
        worker_id="survivor",
        poll_interval=0.02,
        stale_after_seconds=1.0,
        heartbeat_interval=0.05,
        recover_stale=True,
        stale_check_interval=0.0,  # always check stale on first run_once
        handler_modules=mods,
    ) as w:
        assert w.run_once() is True

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        assert done.status == JobStatus.SUCCEEDED
        assert done.attempts == 1

    lines = [ln for ln in counter.read_text().splitlines() if ln.strip()]
    assert len(lines) == 1


def test_two_workers_only_one_completes_after_recovery(db_path):
    """After stale requeue, only the live claim token can finalize."""
    with JobQueue(db_path) as q:
        job = q.enqueue("echo", {"m": 1}, key="fence")
        a = q.claim("a")
        assert a is not None
        token_a = a.claim_token
        _backdate_lease(q, job.id, 100)
        assert q.requeue_stale(stale_after_seconds=1) == [job.id]
        b = q.claim("b")
        assert b is not None
        token_b = b.claim_token
        assert token_a != token_b

        # Race: both try to complete — only b wins
        assert q.complete(job.id, "a", "from-a", claim_token=token_a) is None
        assert q.complete(job.id, "b", "from-b", claim_token=token_b) is not None
        assert q.get(job.id).result == "from-b"
        assert q.complete(job.id, "b", "again", claim_token=token_b) is None


def test_fail_also_requires_claim_token(queue: JobQueue):
    job = queue.enqueue("fail", {}, key="f", max_retries=0)
    claimed = queue.claim("w")
    assert claimed is not None
    assert (
        queue.fail(job.id, "w", "x", claim_token="nope", requeue=False) is None
    )
    out = queue.fail(
        job.id, "w", "x", claim_token=claimed.claim_token, requeue=False
    )
    assert out is not None
    assert out.status == JobStatus.FAILED


def test_migration_adds_claim_columns(tmp_path):
    import sqlite3
    from queueue.db import connect, init_db

    db = tmp_path / "old.db"
    conn = sqlite3.connect(str(db))
    conn.executescript(
        """
        CREATE TABLE jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_key TEXT NOT NULL,
            job_type TEXT NOT NULL,
            payload TEXT NOT NULL DEFAULT '{}',
            status TEXT NOT NULL DEFAULT 'pending',
            priority INTEGER NOT NULL DEFAULT 0,
            attempts INTEGER NOT NULL DEFAULT 0,
            max_retries INTEGER NOT NULL DEFAULT 3,
            timeout_seconds REAL NOT NULL DEFAULT 60.0,
            result TEXT, error TEXT, worker_id TEXT, claimed_at TEXT,
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL, available_at TEXT NOT NULL
        );
        INSERT INTO jobs (job_key, job_type, payload, status, priority, attempts,
            max_retries, timeout_seconds, created_at, updated_at, available_at)
        VALUES ('k','echo','{}','pending',0,0,3,60,
            '2020-01-01T00:00:00.000000Z','2020-01-01T00:00:00.000000Z',
            '2020-01-01T00:00:00.000000Z');
        """
    )
    conn.commit()
    conn.close()

    with JobQueue(db) as q:
        assert q.count() == 1
        c = q.claim("w")
        assert c is not None
        assert c.claim_token
        assert c.heartbeat_at
        q.complete(c.id, "w", "ok", claim_token=c.claim_token)
