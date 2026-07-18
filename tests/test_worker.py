"""Tests for worker execution, retries, timeouts, and graceful shutdown."""

from __future__ import annotations

import threading
import time

import pytest

from queueue.handlers import register
from queueue.models import JobStatus
from queueue.queue import JobQueue
from queueue.worker import JobTimeoutError, Worker


def test_worker_processes_echo(db_path):
    with JobQueue(db_path) as q:
        job = q.enqueue("echo", {"message": "hello"})

    with Worker(db_path, poll_interval=0.05) as w:
        assert w.run_once() is True

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        assert done.status == JobStatus.SUCCEEDED
        assert "hello" in (done.result or "")


def test_worker_retries_then_fails(db_path):
    with JobQueue(db_path) as q:
        job = q.enqueue("fail", {"message": "nope"}, max_retries=2)

    with Worker(db_path, poll_interval=0.01) as w:
        # 3 attempts total
        assert w.run(max_jobs=3) == 3

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        assert done.status == JobStatus.FAILED
        assert done.attempts == 3
        assert "nope" in (done.error or "")


def test_worker_timeout(db_path):
    with JobQueue(db_path) as q:
        # sleep longer than timeout
        job = q.enqueue(
            "sleep",
            {"seconds": 5},
            max_retries=0,
            timeout_seconds=0.2,
        )

    with Worker(db_path, poll_interval=0.05) as w:
        assert w.run_once() is True

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        assert done.status == JobStatus.FAILED
        assert "timed out" in (done.error or "").lower()


def test_unknown_handler_fails_job(db_path):
    with JobQueue(db_path) as q:
        job = q.enqueue("does-not-exist", {}, max_retries=0)

    with Worker(db_path) as w:
        w.run_once()

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        assert done.status == JobStatus.FAILED
        assert "no handler" in (done.error or "").lower()


def test_graceful_shutdown_releases_unstarted_claim(db_path):
    """If shutdown is set before processing, claimed job is released to pending."""
    with JobQueue(db_path) as q:
        job = q.enqueue("echo", {"x": 1})

    with Worker(db_path, poll_interval=0.05) as w:
        w.request_shutdown()
        # run_once claims then sees shutdown and releases
        processed = w.run_once()
        # May return False because job was released without processing
        assert processed is False

    with JobQueue(db_path) as q:
        j = q.get(job.id)
        assert j is not None
        assert j.status == JobStatus.PENDING
        # Not running, not double-completed
        assert j.worker_id is None


def test_graceful_shutdown_finishes_in_flight_job(db_path, tmp_path):
    """Shutdown during processing: in-flight job should complete, not be lost."""
    marker = tmp_path / "started"
    with JobQueue(db_path) as q:
        job = q.enqueue(
            "slow_signal",
            {"seconds": 0.35, "started_marker": str(marker)},
            timeout_seconds=10,
        )

    results = []

    def run_worker():
        with Worker(
            db_path,
            poll_interval=0.05,
            handler_modules=["tests.fixtures.process_handlers"],
        ) as w:
            def on_start(j):
                w.request_shutdown()

            w.on_job_start = on_start
            results.append(w.run(max_jobs=10))

    thr = threading.Thread(target=run_worker)
    thr.start()
    # Wait for child handler to touch marker
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), "handler never started"
    thr.join(timeout=15)
    assert not thr.is_alive()

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        assert done.status == JobStatus.SUCCEEDED
        assert done.result == "done"
        assert done.attempts == 1


def test_two_workers_do_not_double_run(db_path, tmp_path):
    """Two concurrent workers: each job runs exactly once."""
    counter = tmp_path / "counter.txt"
    counter.write_text("")
    n_jobs = 10
    mods = ["tests.fixtures.process_handlers"]
    with JobQueue(db_path) as q:
        for i in range(n_jobs):
            q.enqueue(
                "count_once",
                {"i": i, "counter_path": str(counter), "sleep": 0.02},
                max_retries=0,
            )

    def work(wid: str):
        with Worker(
            db_path,
            worker_id=wid,
            poll_interval=0.02,
            handler_modules=mods,
        ) as w:
            w.run(max_jobs=n_jobs, stop_when_empty=True)

    t1 = threading.Thread(target=work, args=("w1",))
    t2 = threading.Thread(target=work, args=("w2",))
    t1.start()
    t2.start()
    t1.join(timeout=60)
    t2.join(timeout=60)

    lines = [ln for ln in counter.read_text().splitlines() if ln.strip()]
    assert len(lines) == n_jobs

    with JobQueue(db_path) as q:
        assert q.count(JobStatus.SUCCEEDED) == n_jobs
        assert q.count(JobStatus.PENDING) == 0
        assert q.count(JobStatus.RUNNING) == 0


def test_max_jobs_limit(db_path):
    with JobQueue(db_path) as q:
        for _ in range(5):
            q.enqueue("echo", {})

    with Worker(db_path, poll_interval=0.02) as w:
        assert w.run(max_jobs=2) == 2

    with JobQueue(db_path) as q:
        assert q.count(JobStatus.SUCCEEDED) == 2
        assert q.count(JobStatus.PENDING) == 3


def test_stale_recovery_on_run_once(db_path):
    with JobQueue(db_path) as q:
        job = q.enqueue("echo", {"m": "recover"})
        q.claim("crashed")
        # Force claimed_at into the past
        from datetime import datetime, timedelta, timezone

        old = (datetime.now(timezone.utc) - timedelta(hours=1)).strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ"
        )
        q._conn.execute("UPDATE jobs SET claimed_at = ?, heartbeat_at = ? WHERE id = ?", (old, old, job.id))

    with Worker(db_path, stale_after_seconds=10, poll_interval=0.02) as w:
        # Should requeue stale then claim and complete
        assert w.run_once() is True

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        assert done.status == JobStatus.SUCCEEDED
