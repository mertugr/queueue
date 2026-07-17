"""Tests for unique job keys and idempotent enqueue."""

from __future__ import annotations

import threading

import pytest

from queueue.models import DuplicateJobError, JobStatus
from queueue.queue import JobQueue


def test_enqueue_assigns_key(queue: JobQueue):
    job = queue.enqueue("echo", {"m": 1})
    assert job.key
    assert len(job.key) >= 8
    fetched = queue.get(job.id)
    assert fetched is not None
    assert fetched.key == job.key
    assert queue.get_by_key(job.key).id == job.id


def test_enqueue_with_explicit_key(queue: JobQueue):
    job = queue.enqueue("echo", {}, key="order-42")
    assert job.key == "order-42"
    assert queue.get_by_key("order-42").id == job.id


def test_duplicate_key_returns_existing(queue: JobQueue):
    first = queue.enqueue("echo", {"v": 1}, key="same-key")
    second = queue.enqueue("echo", {"v": 2}, key="same-key")
    assert second.id == first.id
    assert second.key == first.key
    # Payload of the original job is unchanged (no duplicate / no overwrite).
    assert first.payload == {"v": 1}
    assert second.payload == {"v": 1}
    assert queue.count() == 1


def test_duplicate_key_error_mode(queue: JobQueue):
    first = queue.enqueue("echo", {}, key="unique-1")
    with pytest.raises(DuplicateJobError) as ei:
        queue.enqueue("echo", {}, key="unique-1", on_duplicate="error")
    assert ei.value.key == "unique-1"
    assert ei.value.existing_id == first.id
    assert queue.count() == 1


def test_empty_key_rejected(queue: JobQueue):
    with pytest.raises(ValueError, match="non-empty"):
        queue.enqueue("echo", {}, key="")
    with pytest.raises(ValueError, match="non-empty"):
        queue.enqueue("echo", {}, key="   ")
    with pytest.raises(ValueError, match="non-empty"):
        queue.get_by_key("")


def test_different_keys_create_different_jobs(queue: JobQueue):
    a = queue.enqueue("echo", {}, key="a")
    b = queue.enqueue("echo", {}, key="b")
    assert a.id != b.id
    assert queue.count() == 2


def test_auto_keys_are_unique(queue: JobQueue):
    jobs = [queue.enqueue("echo", {"i": i}) for i in range(20)]
    keys = {j.key for j in jobs}
    assert len(keys) == 20
    assert queue.count() == 20


def test_duplicate_after_success_still_idempotent(queue: JobQueue):
    job = queue.enqueue("echo", {}, key="once")
    claimed = queue.claim("w")
    assert claimed is not None
    queue.complete(job.id, "w", "ok", claim_token=claimed.claim_token)
    again = queue.enqueue("fail", {"no": True}, key="once")
    assert again.id == job.id
    assert again.status == JobStatus.SUCCEEDED
    assert queue.count() == 1


def test_concurrent_same_key_only_one_row(db_path):
    """Many threads submit the same key; exactly one job row exists."""
    # Initialize schema once so concurrent opens do not race on DDL.
    with JobQueue(db_path) as q:
        pass

    barrier = threading.Barrier(8)
    results: list[int] = []
    lock = threading.Lock()
    errors: list[BaseException] = []

    def worker():
        try:
            q = JobQueue(db_path)
            try:
                barrier.wait(timeout=10)
                job = q.enqueue("echo", {"t": threading.get_ident()}, key="race-key")
                with lock:
                    results.append(job.id)
            finally:
                q.close()
        except BaseException as e:
            with lock:
                errors.append(e)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert not errors, f"worker errors: {errors}"
    assert len(results) == 8
    assert len(set(results)) == 1
    with JobQueue(db_path) as q:
        assert q.count() == 1
        assert q.get_by_key("race-key") is not None


def test_cli_submit_key_idempotent(db_path, capsys):
    from queueue.cli import main

    db = str(db_path)
    assert main(["--db", db, "submit", "echo", "-k", "cli-key", "-p", '{"a":1}']) == 0
    out1 = capsys.readouterr().out
    assert "enqueued" in out1
    assert "cli-key" in out1

    assert main(["--db", db, "submit", "echo", "-k", "cli-key", "-p", '{"a":2}']) == 0
    out2 = capsys.readouterr().out
    assert "exists" in out2
    assert "cli-key" in out2

    with JobQueue(db) as q:
        assert q.count() == 1
        job = q.get_by_key("cli-key")
        assert job is not None
        assert job.payload == {"a": 1}


def test_cli_fail_if_exists(db_path, capsys):
    from queueue.cli import main

    db = str(db_path)
    assert main(["--db", db, "submit", "echo", "-k", "x", "--fail-if-exists"]) == 0
    capsys.readouterr()
    assert main(["--db", db, "submit", "echo", "-k", "x", "--fail-if-exists"]) == 1
    err = capsys.readouterr().err
    assert "already exists" in err


def test_list_shows_key(db_path, capsys):
    from queueue.cli import main

    db = str(db_path)
    main(["--db", db, "submit", "echo", "-k", "visible-key"])
    capsys.readouterr()
    main(["--db", db, "list"])
    out = capsys.readouterr().out
    assert "visible-key" in out
