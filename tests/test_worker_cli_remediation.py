"""Tests for review remediation: retry_delay, stop-when-empty, CLI bounds, path base."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path

import pytest

from queueue.cli import MAX_WORKERS, main
from queueue.db import MAX_RETRIES, MAX_TIMEOUT_SECONDS
from queueue.models import JobStatus
from queueue.queue import JobQueue
from queueue.worker import Worker


def test_worker_retry_delay_on_handler_error(db_path):
    """Handler failures pass retry_delay_seconds into queue.fail (not timeouts)."""
    with JobQueue(db_path) as q:
        job = q.enqueue("fail", {"message": "boom"}, max_retries=2)

    delay = 2.0
    before = datetime.now(timezone.utc)
    with Worker(db_path, poll_interval=0.01, retry_delay_seconds=delay) as w:
        assert w.run_once() is True

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        assert done.status == JobStatus.PENDING
        # available_at should be pushed out by roughly delay seconds
        avail = datetime.fromisoformat(done.available_at.replace("Z", "+00:00"))
        delta = (avail - before).total_seconds()
        assert delta >= delay - 0.5
        # Not immediately claimable
        assert q.claim("other") is None


def test_worker_retry_delay_not_applied_on_timeout(db_path):
    """Timeouts do not apply retry_delay_seconds."""
    with JobQueue(db_path) as q:
        job = q.enqueue(
            "sleep",
            {"seconds": 5},
            max_retries=1,
            timeout_seconds=0.15,
        )

    with Worker(db_path, poll_interval=0.01, retry_delay_seconds=3600.0) as w:
        assert w.run_once() is True

    with JobQueue(db_path) as q:
        done = q.get(job.id)
        assert done is not None
        # Should be requeued without long delay → claimable soon
        assert done.status == JobStatus.PENDING
        claimed = q.claim("w2")
        assert claimed is not None
        assert claimed.id == job.id


def test_worker_stop_when_empty(db_path):
    with JobQueue(db_path) as q:
        q.enqueue("echo", {"message": "a"})
        q.enqueue("echo", {"message": "b"})

    with Worker(db_path, poll_interval=0.01) as w:
        n = w.run(stop_when_empty=True)
    assert n == 2

    with JobQueue(db_path) as q:
        assert q.stats().get("pending", 0) == 0
        assert q.stats().get("succeeded", 0) == 2


def test_cli_stop_when_empty(db_path, capsys):
    db = str(db_path)
    assert main(["--db", db, "submit", "echo", "-p", '{"message":"x"}']) == 0
    capsys.readouterr()
    rc = main(["--db", db, "work", "--stop-when-empty", "--poll-interval", "0.05"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "processing 1 job" in out

    with JobQueue(db) as q:
        assert q.get(1).status == JobStatus.SUCCEEDED


def test_cli_max_retries_bound(db_path, capsys):
    db = str(db_path)
    rc = main(
        ["--db", db, "submit", "echo", "-p", "{}", "--max-retries", str(MAX_RETRIES + 1)]
    )
    assert rc == 2
    err = capsys.readouterr().err
    assert "max_retries" in err
    assert str(MAX_RETRIES) in err


def test_cli_timeout_bound(db_path, capsys):
    db = str(db_path)
    rc = main(
        [
            "--db",
            db,
            "submit",
            "echo",
            "-p",
            "{}",
            "--timeout",
            str(MAX_TIMEOUT_SECONDS + 1),
        ]
    )
    assert rc == 2
    err = capsys.readouterr().err
    assert "timeout" in err


def test_cli_workers_bound(db_path, capsys):
    db = str(db_path)
    rc = main(
        ["--db", db, "supervise", "--workers", str(MAX_WORKERS + 1)]
    )
    assert rc == 2
    err = capsys.readouterr().err
    assert "workers" in err
    assert str(MAX_WORKERS) in err


def test_cli_list_no_payload_by_default(db_path, capsys):
    db = str(db_path)
    secret = "super-secret-payload-value"
    assert main(["--db", db, "submit", "echo", "-p", f'{{"message":"{secret}"}}']) == 0
    capsys.readouterr()

    assert main(["--db", db, "list"]) == 0
    out = capsys.readouterr().out
    assert secret not in out
    assert "echo" in out
    assert "pending" in out

    assert main(["--db", db, "list", "-v"]) == 0
    verbose = capsys.readouterr().out
    assert secret in verbose


def test_cli_db_base_resolves_under_base(db_path, monkeypatch, capsys):
    base = db_path.parent
    monkeypatch.setenv("QUEUEUE_DB_BASE", str(base))
    # Relative path should land under base
    rc = main(["--db", db_path.name, "submit", "echo", "-p", "{}"])
    assert rc == 0
    with JobQueue(db_path) as q:
        assert q.get(1) is not None


def test_cli_db_base_rejects_escape(tmp_path, monkeypatch, capsys):
    base = tmp_path / "allowed"
    base.mkdir()
    outside = tmp_path / "outside.db"
    monkeypatch.setenv("QUEUEUE_DB_BASE", str(base))
    rc = main(["--db", str(outside), "submit", "echo", "-p", "{}"])
    assert rc == 2
    err = capsys.readouterr().err
    assert "escapes" in err or "QUEUEUE_DB_BASE" in err


def test_cli_worker_id_help_mentions_unique():
    from queueue.cli import build_parser

    parser = build_parser()
    work = None
    for action in parser._subparsers._actions:
        if getattr(action, "choices", None) and "work" in action.choices:
            work = action.choices["work"]
            break
    assert work is not None
    worker_id_help = None
    for action in work._actions:
        if "--worker-id" in (action.option_strings or []):
            worker_id_help = action.help or ""
            break
    assert worker_id_help is not None
    assert "unique per live process" in worker_id_help
