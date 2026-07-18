"""Tests for bulk enqueue API and CLI."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from queueue.cli import main
from queueue.db import MAX_BULK_ENQUEUE
from queueue.models import DuplicateJobError, JobStatus
from queueue.queue import JobQueue


def test_bulk_insert_n_jobs(queue: JobQueue):
    n = 50
    items = [
        {"type": "echo", "payload": {"i": i}, "key": f"bulk-{i}"}
        for i in range(n)
    ]
    jobs = queue.enqueue_bulk(items)
    assert len(jobs) == n
    assert queue.count() == n
    assert all(j.status == JobStatus.PENDING for j in jobs)
    assert {j.key for j in jobs} == {f"bulk-{i}" for i in range(n)}
    # Payloads preserved.
    by_key = {j.key: j for j in jobs}
    assert by_key["bulk-7"].payload == {"i": 7}


def test_bulk_accepts_job_type_alias(queue: JobQueue):
    jobs = queue.enqueue_bulk(
        [
            {"job_type": "echo", "payload": {"a": 1}, "key": "jt"},
            {"type": "echo", "payload": {"b": 2}, "key": "t"},
        ]
    )
    assert len(jobs) == 2
    assert jobs[0].job_type == "echo"
    assert jobs[1].job_type == "echo"


def test_bulk_duplicate_keys_return_existing(queue: JobQueue):
    first = queue.enqueue("echo", {"v": 1}, key="dup-key")
    jobs = queue.enqueue_bulk(
        [
            {"type": "echo", "payload": {"v": 99}, "key": "dup-key"},
            {"type": "echo", "payload": {"v": 2}, "key": "new-key"},
        ],
        on_duplicate="return_existing",
    )
    assert len(jobs) == 2
    assert jobs[0].id == first.id
    assert jobs[0].payload == {"v": 1}  # original, not overwritten
    assert jobs[1].key == "new-key"
    assert queue.count() == 2  # no extras for the duplicate


def test_bulk_duplicate_within_batch_return_existing(queue: JobQueue):
    jobs = queue.enqueue_bulk(
        [
            {"type": "echo", "payload": {"v": 1}, "key": "same"},
            {"type": "echo", "payload": {"v": 2}, "key": "same"},
        ],
        on_duplicate="return_existing",
    )
    assert len(jobs) == 2
    assert jobs[0].id == jobs[1].id
    assert jobs[0].payload == {"v": 1}
    assert queue.count() == 1


def test_bulk_on_duplicate_error_rolls_back(queue: JobQueue):
    existing = queue.enqueue("echo", {}, key="already")
    before = queue.count()
    assert before == 1

    with pytest.raises(DuplicateJobError) as ei:
        queue.enqueue_bulk(
            [
                {"type": "echo", "payload": {}, "key": "fresh-a"},
                {"type": "echo", "payload": {}, "key": "already"},
                {"type": "echo", "payload": {}, "key": "fresh-b"},
            ],
            on_duplicate="error",
        )
    assert ei.value.key == "already"
    assert ei.value.existing_id == existing.id

    # Full rollback: no partial insert of fresh-a / fresh-b.
    assert queue.count() == before
    assert queue.get_by_key("fresh-a") is None
    assert queue.get_by_key("fresh-b") is None
    assert queue.get_by_key("already").id == existing.id


def test_bulk_on_duplicate_error_within_batch_rolls_back(queue: JobQueue):
    before = queue.count()
    with pytest.raises(DuplicateJobError):
        queue.enqueue_bulk(
            [
                {"type": "echo", "key": "x"},
                {"type": "echo", "key": "y"},
                {"type": "echo", "key": "x"},  # duplicate of first in batch
            ],
            on_duplicate="error",
        )
    assert queue.count() == before
    assert queue.get_by_key("x") is None
    assert queue.get_by_key("y") is None


def test_bulk_empty(queue: JobQueue):
    assert queue.enqueue_bulk([]) == []
    assert queue.count() == 0


def test_bulk_oversized_batch_rejected(queue: JobQueue):
    items = [{"type": "echo"} for _ in range(MAX_BULK_ENQUEUE + 1)]
    with pytest.raises(ValueError, match="exceeds max"):
        queue.enqueue_bulk(items)
    assert queue.count() == 0


def test_bulk_validation_rejects_bad_items(queue: JobQueue):
    with pytest.raises(ValueError, match="job_type"):
        queue.enqueue_bulk([{"payload": {}}])
    with pytest.raises(ValueError, match="non-empty"):
        queue.enqueue_bulk([{"type": "", "key": "k"}])
    with pytest.raises(ValueError, match="max_retries"):
        queue.enqueue_bulk([{"type": "echo", "max_retries": -1}])
    with pytest.raises(ValueError, match="timeout"):
        queue.enqueue_bulk([{"type": "echo", "timeout_seconds": 0}])
    assert queue.count() == 0


def test_bulk_auto_keys_unique(queue: JobQueue):
    jobs = queue.enqueue_bulk([{"type": "echo"} for _ in range(10)])
    assert len({j.key for j in jobs}) == 10


def test_bulk_optional_fields(queue: JobQueue):
    jobs = queue.enqueue_bulk(
        [
            {
                "type": "echo",
                "payload": {"m": 1},
                "key": "prio",
                "priority": 5,
                "max_retries": 1,
                "timeout_seconds": 12.5,
                "delay_seconds": 0,
                "tags": ["a", "b"],  # ignored if no tags column
            }
        ]
    )
    assert len(jobs) == 1
    j = jobs[0]
    assert j.priority == 5
    assert j.max_retries == 1
    assert j.timeout_seconds == 12.5
    assert j.key == "prio"


def test_cli_submit_bulk_file(db_path, tmp_path, capsys):
    db = str(db_path)
    path = tmp_path / "jobs.json"
    path.write_text(
        json.dumps(
            [
                {"type": "echo", "payload": {"message": "a"}, "key": "k1"},
                {"type": "echo", "payload": {"message": "b"}, "key": "k2"},
            ]
        ),
        encoding="utf-8",
    )
    rc = main(["--db", db, "submit-bulk", str(path)])
    assert rc == 0
    out = capsys.readouterr().out
    assert "2 returned" in out
    assert "2 enqueued" in out
    assert "0 existing" in out

    with JobQueue(db) as q:
        assert q.count() == 2
        assert q.get_by_key("k1") is not None

    # Second run: both keys exist → existing counts.
    rc = main(["--db", db, "submit-bulk", str(path)])
    assert rc == 0
    out = capsys.readouterr().out
    assert "2 returned" in out
    assert "0 enqueued" in out
    assert "2 existing" in out


def test_cli_submit_bulk_fail_if_exists(db_path, tmp_path, capsys):
    db = str(db_path)
    path = tmp_path / "jobs.json"
    path.write_text(
        json.dumps(
            [
                {"type": "echo", "key": "a"},
                {"type": "echo", "key": "b"},
            ]
        ),
        encoding="utf-8",
    )
    assert main(["--db", db, "submit-bulk", str(path)]) == 0
    capsys.readouterr()

    path2 = tmp_path / "jobs2.json"
    path2.write_text(
        json.dumps(
            [
                {"type": "echo", "key": "new"},
                {"type": "echo", "key": "a"},
            ]
        ),
        encoding="utf-8",
    )
    rc = main(["--db", db, "submit-bulk", str(path2), "--fail-if-exists"])
    assert rc == 1
    err = capsys.readouterr().err
    assert "already exists" in err

    with JobQueue(db) as q:
        assert q.count() == 2
        assert q.get_by_key("new") is None
