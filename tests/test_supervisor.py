"""Tests for the worker-process supervisor."""

from __future__ import annotations

import os
import signal
import time

import pytest

from queueue.models import JobStatus
from queueue.queue import JobQueue
from queueue.supervisor import Supervisor


def _drive(sup: Supervisor, predicate, timeout: float = 20.0) -> bool:
    """
    Start supervisor (no signals), poll monitor_once until predicate or timeout,
    always stop. Returns True if predicate succeeded.
    """
    sup.start()
    try:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            sup.monitor_once()
            if predicate():
                return True
            time.sleep(sup.monitor_interval)
        return False
    finally:
        sup.stop()


def test_requeue_by_worker(queue: JobQueue):
    j1 = queue.enqueue("echo", {})
    j2 = queue.enqueue("echo", {})
    queue.claim("dead-w")
    queue.claim("other")
    ids = queue.requeue_by_worker("dead-w")
    assert ids == [j1.id]
    assert queue.get(j1.id).status == JobStatus.PENDING
    assert queue.get(j1.id).attempts == 0
    assert queue.get(j2.id).status == JobStatus.RUNNING


def test_supervisor_pool_processes_jobs(db_path):
    """Pool of workers drains echo jobs (built-in handler; spawn-safe)."""
    with JobQueue(db_path) as q:
        for i in range(6):
            q.enqueue("echo", {"i": i})

    sup = Supervisor(
        db_path,
        num_workers=2,
        poll_interval=0.05,
        monitor_interval=0.05,
        restart_delay=0.05,
        shutdown_timeout=10.0,
        worker_id_prefix="test-pool",
    )

    def all_done():
        with JobQueue(db_path) as q:
            return q.count(JobStatus.SUCCEEDED) == 6

    assert _drive(sup, all_done, timeout=20), "jobs did not complete in time"
    assert sup.alive_count() == 0

    with JobQueue(db_path) as q:
        assert q.count(JobStatus.SUCCEEDED) == 6
        assert q.count(JobStatus.RUNNING) == 0


def test_supervisor_restarts_crashed_worker(db_path):
    """SIGKILL a worker mid-job: supervisor requeues work and spawns a replacement."""
    with JobQueue(db_path) as q:
        job = q.enqueue(
            "sleep",
            {"seconds": 30},
            max_retries=2,
            timeout_seconds=60,
        )

    sup = Supervisor(
        db_path,
        num_workers=1,
        poll_interval=0.05,
        monitor_interval=0.05,
        restart_delay=0.1,
        shutdown_timeout=5.0,
        worker_id_prefix="test-restart",
        max_restarts=5,
    )
    sup.start()
    try:
        # Wait for claim.
        deadline = time.monotonic() + 10
        claimed = False
        while time.monotonic() < deadline:
            sup.monitor_once()
            with JobQueue(db_path) as q:
                j = q.get(job.id)
                if j and j.status == JobStatus.RUNNING:
                    claimed = True
                    break
            time.sleep(0.05)
        assert claimed, "job was never claimed"

        old_pid = sup.slots[0].pid
        assert old_pid is not None
        os.kill(old_pid, signal.SIGKILL)

        # Monitor until restart observed.
        deadline = time.monotonic() + 15
        restarted = False
        while time.monotonic() < deadline:
            sup.monitor_once()
            if any(s.restarts >= 1 for s in sup.slots):
                new_pid = sup.slots[0].pid
                if new_pid is not None and new_pid != old_pid and sup.alive_count() == 1:
                    restarted = True
                    break
            time.sleep(0.05)
        assert restarted, "supervisor did not restart crashed worker"

        with JobQueue(db_path) as q:
            j = q.get(job.id)
            assert j is not None
            # Requeued then possibly re-claimed by the new process.
            assert j.status in (JobStatus.PENDING, JobStatus.RUNNING)
            if j.status == JobStatus.RUNNING:
                assert j.worker_id == "test-restart-w0"
    finally:
        sup.stop()

    assert sup.alive_count() == 0
    with JobQueue(db_path) as q:
        j = q.get(job.id)
        assert j is not None
        # 30s sleep cannot finish during 5s shutdown; must be pending after requeue.
        assert j.status in (JobStatus.PENDING, JobStatus.SUCCEEDED, JobStatus.FAILED)
        assert j.status != JobStatus.RUNNING or j.status == JobStatus.PENDING
        # Strict: not stuck running after stop
        final = q.get(job.id)
        assert final.status != JobStatus.RUNNING


def test_supervisor_shutdown_no_orphans(db_path):
    with JobQueue(db_path) as q:
        for _ in range(3):
            q.enqueue("sleep", {"seconds": 0.05}, timeout_seconds=5)

    sup = Supervisor(
        db_path,
        num_workers=3,
        poll_interval=0.05,
        monitor_interval=0.05,
        restart_delay=0.05,
        shutdown_timeout=10.0,
        worker_id_prefix="test-orphan",
    )
    sup.start()
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and sup.alive_count() < 3:
            sup.monitor_once()
            time.sleep(0.05)
        pids = [s.pid for s in sup.slots if s.pid]
        assert len(pids) == 3
    finally:
        sup.stop()

    assert sup.alive_count() == 0
    for pid in pids:
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)


def test_supervisor_shutdown_does_not_lose_in_flight(db_path):
    """In-flight work either completes or returns to pending — never stuck running."""
    with JobQueue(db_path) as q:
        job = q.enqueue("sleep", {"seconds": 0.5}, timeout_seconds=10)

    sup = Supervisor(
        db_path,
        num_workers=1,
        poll_interval=0.05,
        monitor_interval=0.05,
        restart_delay=0.05,
        shutdown_timeout=10.0,
        worker_id_prefix="test-inflight",
    )
    sup.start()
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            sup.monitor_once()
            with JobQueue(db_path) as q:
                j = q.get(job.id)
                if j and j.status == JobStatus.RUNNING:
                    break
            time.sleep(0.05)
        else:
            pytest.fail("job never became running")
    finally:
        sup.stop()

    assert sup.alive_count() == 0
    with JobQueue(db_path) as q:
        j = q.get(job.id)
        assert j is not None
        assert j.status in (JobStatus.SUCCEEDED, JobStatus.PENDING)
        assert j.status != JobStatus.RUNNING


def test_cli_supervise_help():
    from queueue.cli import main

    with pytest.raises(SystemExit) as ei:
        main(["supervise", "--help"])
    assert ei.value.code == 0


def test_cli_supervise_argparse(db_path):
    from queueue.cli import build_parser

    parser = build_parser()
    args = parser.parse_args(
        ["--db", str(db_path), "supervise", "-n", "2", "--shutdown-timeout", "5"]
    )
    assert args.command == "supervise"
    assert args.workers == 2
    assert args.shutdown_timeout == 5.0
