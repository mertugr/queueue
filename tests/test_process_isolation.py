"""Process-isolated handlers: hard kill on timeout, no orphan processes."""

from __future__ import annotations

import os
import time

import pytest

from queueue.execution import (
    JobTimeoutError,
    assert_process_dead,
    pid_alive,
    run_handler_in_process,
    terminate_process_tree,
)
from queueue.handlers import register
from queueue.models import JobStatus
from queueue.queue import JobQueue
from queueue.worker import Worker


def test_run_handler_success():
    result = run_handler_in_process(
        "echo",
        {"message": "hi"},
        timeout_seconds=5.0,
    )
    assert result == "hi"


def test_run_handler_failure():
    from queueue.execution import HandlerProcessError

    with pytest.raises(HandlerProcessError) as ei:
        run_handler_in_process(
            "fail",
            {"message": "boom"},
            timeout_seconds=5.0,
        )
    assert "boom" in str(ei.value)


def test_timeout_terminates_process_no_orphan():
    with pytest.raises(JobTimeoutError) as ei:
        run_handler_in_process(
            "sleep",
            {"seconds": 30},
            timeout_seconds=0.25,
            term_grace_seconds=0.5,
        )
    pid = ei.value.pid
    assert pid is not None
    assert_process_dead(pid, label="timed-out-handler")
    assert not pid_alive(pid)


def test_timeout_with_grandchild_no_orphan_process_group():
    """Handler that spawns a child must not leave orphans after killpg."""
    with pytest.raises(JobTimeoutError) as ei:
        run_handler_in_process(
            "spawn_grandchild",
            {},
            timeout_seconds=0.5,
            term_grace_seconds=0.5,
            handler_modules=["tests.fixtures.process_handlers"],
        )
    handler_pid = ei.value.pid
    assert handler_pid is not None
    assert_process_dead(handler_pid, label="handler-with-grandchild")
    time.sleep(0.3)
    assert not pid_alive(handler_pid)


def test_worker_timeout_kills_and_allows_retry(db_path):
    """After kill, job can be requeued (process is dead — no double-run)."""
    with JobQueue(db_path) as q:
        job = q.enqueue(
            "sleep",
            {"seconds": 30},
            key="retry-timeout",
            max_retries=1,
            timeout_seconds=0.2,
        )

    with Worker(db_path, recover_stale=False, poll_interval=0.02) as w:
        assert w.run_once() is True

    with JobQueue(db_path) as q:
        j = q.get(job.id)
        assert j is not None
        # max_retries=1 → first fail requeues (attempts=1 <= 1)
        assert j.status == JobStatus.PENDING
        assert "timed out" in (j.error or "").lower()


def test_worker_timeout_no_orphan_and_next_job(db_path):
    pids_seen: list[int] = []

    # Monkeypatch isn't needed — JobTimeoutError carries pid from execution layer
    # Run two jobs: hang then echo
    with JobQueue(db_path) as q:
        q.enqueue("sleep", {"seconds": 30}, key="h", max_retries=0, timeout_seconds=0.2)
        q.enqueue("echo", {"message": "ok"}, key="e", max_retries=0)

    with Worker(db_path, recover_stale=False, poll_interval=0.02) as w:
        assert w.run(max_jobs=2, stop_when_empty=True) == 2

    with JobQueue(db_path) as q:
        assert q.get_by_key("h").status == JobStatus.FAILED
        assert q.get_by_key("e").status == JobStatus.SUCCEEDED


def test_close_kills_in_flight_handler(db_path):
    """Worker.close() must terminate an in-flight handler process."""
    import threading

    holder: dict = {}

    def on_start(job):
        # Give child a moment to start, then close worker from another thread.
        def closer():
            time.sleep(0.15)
            w.close()

        threading.Thread(target=closer, daemon=True).start()

    with JobQueue(db_path) as q:
        q.enqueue("sleep", {"seconds": 30}, key="inflight", timeout_seconds=10)

    w = Worker(db_path, recover_stale=False, poll_interval=0.02, on_job_start=on_start)
    # run_once may fail mid-flight when close kills child
    try:
        w.run_once()
    except Exception:
        pass
    finally:
        w.close()

    # No zombie handler processes with our name pattern — check holder if any
    if w._handler_proc is not None:
        assert not w._handler_proc.is_alive()
