"""Tests for queue purge."""

from __future__ import annotations

import pytest

from queueue.models import JobStatus
from queueue.queue import JobQueue


def test_purge_defaults_to_terminal_jobs(queue: JobQueue):
    """Process terminal jobs first, leave one pending at the end."""
    # succeed
    j = queue.enqueue("echo", {}, key="to-succeed")
    c = queue.claim("w")
    assert c is not None and c.id == j.id
    queue.complete(c.id, "w", "ok", claim_token=c.claim_token)

    # fail
    j = queue.enqueue("echo", {}, key="to-fail", max_retries=0)
    c = queue.claim("w")
    assert c is not None and c.id == j.id
    queue.fail(c.id, "w", "boom", requeue=False, claim_token=c.claim_token)

    # cancel
    j = queue.enqueue("echo", {}, key="to-cancel")
    assert queue.cancel(j.id) is not None

    # pending survivor
    pending = queue.enqueue("echo", {}, key="keep-pending")

    result = queue.purge()
    assert result["total"] == 3
    assert result["succeeded"] == 1
    assert result["failed"] == 1
    assert result["cancelled"] == 1
    assert queue.count() == 1
    assert queue.get_by_key("keep-pending").id == pending.id
    assert queue.get_by_key("to-succeed") is None


def test_purge_by_status_pending(queue: JobQueue):
    s = queue.enqueue("echo", {}, key="s")
    c = queue.claim("w")
    assert c is not None and c.id == s.id
    queue.complete(c.id, "w", "ok", claim_token=c.claim_token)

    queue.enqueue("echo", {}, key="p1")
    queue.enqueue("echo", {}, key="p2")

    assert queue.count(JobStatus.PENDING) == 2
    assert queue.count(JobStatus.SUCCEEDED) == 1

    result = queue.purge(statuses=["pending"])
    assert result["total"] == 2
    assert result["pending"] == 2
    assert queue.get_by_key("p1") is None
    assert queue.get_by_key("p2") is None
    assert queue.get_by_key("s").status == JobStatus.SUCCEEDED


def test_purge_refuses_running_without_flag(queue: JobQueue):
    queue.enqueue("echo", {}, key="r")
    queue.claim("w")
    with pytest.raises(ValueError, match="include_running"):
        queue.purge(statuses=["running"])
    assert queue.count(JobStatus.RUNNING) == 1


def test_purge_running_with_flag(queue: JobQueue):
    queue.enqueue("echo", {}, key="r")
    queue.claim("w")
    result = queue.purge(statuses=["running"], include_running=True)
    assert result["total"] == 1
    assert queue.count() == 0


def test_purge_empty(queue: JobQueue):
    result = queue.purge()
    assert result["total"] == 0


def test_purge_keeps_running(queue: JobQueue):
    queue.enqueue("echo", {}, key="run")
    queue.claim("w")

    done = queue.enqueue("echo", {}, key="done")
    c = queue.claim("w")
    assert c is not None and c.id == done.id
    queue.complete(c.id, "w", "ok", claim_token=c.claim_token)

    queue.enqueue("echo", {}, key="pend")

    result = queue.purge(
        statuses=["pending", "succeeded", "failed", "cancelled"],
    )
    assert result["total"] == 2  # done + pend
    assert queue.count() == 1
    assert queue.get_by_key("run").status == JobStatus.RUNNING


def test_cli_purge_terminal(db_path, capsys):
    from queueue.cli import main

    db = str(db_path)
    main(["--db", db, "submit", "echo", "-k", "a"])
    main(["--db", db, "work", "--max-jobs", "1", "--poll-interval", "0.01"])
    capsys.readouterr()

    rc = main(["--db", db, "purge"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "purged 1" in out

    with JobQueue(db) as q:
        assert q.count() == 0


def test_cli_purge_all_requires_yes(db_path, capsys):
    from queueue.cli import main

    db = str(db_path)
    main(["--db", db, "submit", "echo", "-k", "a"])
    capsys.readouterr()
    rc = main(["--db", db, "purge", "--all"])
    assert rc == 2
    assert "--yes" in capsys.readouterr().err

    rc = main(["--db", db, "purge", "--all", "--yes"])
    assert rc == 0
    assert "purged 1" in capsys.readouterr().out
    with JobQueue(db) as q:
        assert q.count() == 0


def test_cli_purge_status_pending_requires_yes(db_path, capsys):
    from queueue.cli import main

    db = str(db_path)
    main(["--db", db, "submit", "echo", "-k", "a"])
    capsys.readouterr()
    assert main(["--db", db, "purge", "--status", "pending"]) == 2
    assert main(["--db", db, "purge", "--status", "pending", "--yes"]) == 0
    with JobQueue(db) as q:
        assert q.count() == 0
