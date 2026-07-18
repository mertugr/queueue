"""Regression tests for cross-cutting reliability fixes."""

from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest

from queueue.handlers import MAX_SLEEP_SECONDS, clear_handlers, get_handler, register
from queueue.models import JobStatus
from queueue.queue import JobQueue
from queueue.supervisor import Supervisor
from queueue.worker import Worker, load_handler_modules


def test_timeout_kills_handler_no_orphan(db_path):
    """Timed-out handler process is killed; no orphan PID remains."""
    import os
    from queueue.execution import assert_process_dead, pid_alive, run_handler_in_process
    from queueue.execution import JobTimeoutError as JTE

    # Direct execution API: hang then timeout
    # Use built-in sleep with long duration
    try:
        run_handler_in_process(
            "sleep",
            {"seconds": 30},
            timeout_seconds=0.2,
            term_grace_seconds=0.3,
        )
        pytest.fail("expected JobTimeoutError")
    except JTE as e:
        assert e.pid is not None
        assert_process_dead(e.pid, label="handler-child")
        assert not pid_alive(e.pid)

    # Via worker: max_retries=0 → failed; process must be gone
    with JobQueue(db_path) as q:
        job = q.enqueue(
            "sleep",
            {"seconds": 30},
            key="to1",
            max_retries=0,
            timeout_seconds=0.2,
        )

    with Worker(
        db_path,
        worker_id="w-timeout",
        poll_interval=0.02,
        recover_stale=False,
    ) as w:
        assert w.run_once() is True

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        assert done.status == JobStatus.FAILED
        assert "timed out" in (done.error or "").lower()


def test_timeout_worker_can_process_next_job(db_path):
    """After a timeout kill, worker can still process new jobs."""
    with JobQueue(db_path) as q:
        q.enqueue("sleep", {"seconds": 30}, key="hang", max_retries=0, timeout_seconds=0.15)
        q.enqueue("echo", {"message": "next"}, key="next", max_retries=0)

    with Worker(db_path, poll_interval=0.02, recover_stale=False) as w:
        assert w.run(max_jobs=2, stop_when_empty=True) == 2

    with JobQueue(db_path) as q:
        hang = q.get_by_key("hang")
        nxt = q.get_by_key("next")
        assert hang is not None and hang.status == JobStatus.FAILED
        assert nxt is not None and nxt.status == JobStatus.SUCCEEDED


def test_jobqueue_lock_allows_concurrent_heartbeat_and_complete(db_path):
    """Heartbeat and complete on one JobQueue must not raise under concurrency."""
    with JobQueue(db_path) as q:
        q.enqueue("echo", {}, key="c")
        claimed = q.claim("w")
        assert claimed is not None
        token = claimed.claim_token
        assert token
        errors: list[BaseException] = []
        stop = threading.Event()

        def hammer_hb():
            try:
                while not stop.is_set():
                    q.heartbeat(claimed.id, "w", claim_token=token)
            except BaseException as e:
                errors.append(e)

        t = threading.Thread(target=hammer_hb)
        t.start()
        time.sleep(0.05)
        for _ in range(20):
            q.heartbeat(claimed.id, "w", claim_token=token)
        done = q.complete(claimed.id, "w", "ok", claim_token=token)
        stop.set()
        t.join(timeout=2)
        assert done is not None
        assert done.status == JobStatus.SUCCEEDED
        assert not errors, errors


def test_stale_check_throttled(db_path, monkeypatch):
    """requeue_stale must not run on every run_once when interval not elapsed."""
    calls = {"n": 0}
    real = JobQueue.requeue_stale

    def counting(self, stale_after_seconds=30.0):
        calls["n"] += 1
        return real(self, stale_after_seconds)

    monkeypatch.setattr(JobQueue, "requeue_stale", counting)

    with JobQueue(db_path) as q:
        for i in range(3):
            q.enqueue("echo", {"i": i}, key=f"k{i}")

    with Worker(
        db_path,
        poll_interval=0.01,
        recover_stale=True,
        stale_after_seconds=30.0,
        stale_check_interval=10.0,  # long — only first check in a quick drain
    ) as w:
        w.run(max_jobs=3, stop_when_empty=True)

    # Without throttle: 3 claims + empty polls would call many times.
    # With interval 10s, expect a single stale check for the short run.
    assert calls["n"] == 1


def test_handler_modules_loaded(tmp_path, db_path):
    """Worker loads handler_modules so custom types resolve in this process."""
    mod_dir = tmp_path / "pkg"
    mod_dir.mkdir()
    (mod_dir / "__init__.py").write_text("")
    (mod_dir / "jobs.py").write_text(
        "from queueue.handlers import register\n"
        "@register('from_module')\n"
        "def h(payload):\n"
        "    return payload.get('x', 1)\n"
    )
    import sys

    sys.path.insert(0, str(tmp_path))
    try:
        # Ensure not already loaded
        clear_handlers()
        assert get_handler("from_module") is None
        load_handler_modules(["pkg.jobs"])
        assert get_handler("from_module") is not None

        with JobQueue(db_path) as q:
            q.enqueue("from_module", {"x": 99}, key="m1")
        with Worker(db_path, handler_modules=["pkg.jobs"], recover_stale=False) as w:
            assert w.run_once() is True
        with JobQueue(db_path) as q:
            job = q.get_by_key("m1")
            assert job is not None
            assert job.status == JobStatus.SUCCEEDED
            assert "99" in (job.result or "")
    finally:
        sys.path.remove(str(tmp_path))
        clear_handlers()


def test_max_restarts_not_bypassed_by_empty_slot(db_path):
    """Exhausted max_restarts must not respawn via empty-slot fill path."""
    with JobQueue(db_path) as q:
        # Long sleep so we can kill mid-job
        q.enqueue("sleep", {"seconds": 30}, key="s", timeout_seconds=60)

    sup = Supervisor(
        db_path,
        num_workers=1,
        poll_interval=0.05,
        monitor_interval=0.05,
        restart_delay=0.05,
        shutdown_timeout=5.0,
        max_restarts=0,  # zero restarts allowed after first death
        worker_id_prefix="cap",
        stale_after_seconds=30.0,
    )
    sup.start()
    try:
        # Wait for first spawn
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and sup.alive_count() < 1:
            time.sleep(0.05)
        assert sup.alive_count() == 1
        pid = sup.slots[0].pid
        assert pid is not None
        import os, signal as sig

        os.kill(pid, sig.SIGKILL)
        # Drive monitor many times — must not resurrect forever
        for _ in range(20):
            sup.monitor_once()
            time.sleep(0.05)
        assert sup.slots[0].abandoned is True
        assert sup.alive_count() == 0
        # restarts may be 0 because first death with max_restarts=0 never increments?
        # Looking at code: on death, if restarts >= max_restarts (0 >= 0), abandon without increment.
        # So first death with max_restarts=0 means no restart - correct (0 restarts allowed means never restart after death).
        assert sup.slots[0].process is None
    finally:
        sup.stop()


def test_register_refuses_overwrite():
    @register("unique_type_xyz")
    def a(payload):
        return 1

    with pytest.raises(ValueError, match="already registered"):

        @register("unique_type_xyz")
        def b(payload):
            return 2

    register("unique_type_xyz", lambda p: 3, replace=True)
    assert get_handler("unique_type_xyz")( {}) == 3
    clear_handlers()


def test_sleep_handler_capped(monkeypatch):
    clear_handlers()
    h = get_handler("sleep")
    assert h is not None
    slept = {}

    def fake_sleep(sec):
        slept["sec"] = sec

    monkeypatch.setattr("queueue.handlers.time.sleep", fake_sleep)
    out = h({"seconds": 10_000})
    assert slept["sec"] == MAX_SLEEP_SECONDS
    assert str(MAX_SLEEP_SECONDS) in out
    h({"seconds": 0.25})
    assert slept["sec"] == 0.25
