"""CLI integration tests."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from queueue.cli import main
from queueue.models import JobStatus
from queueue.queue import JobQueue


def test_cli_submit_list_status_cancel(db_path, capsys):
    db = str(db_path)
    rc = main(["--db", db, "submit", "echo", "-p", '{"message":"cli"}', "--max-retries", "1"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "enqueued job #" in out

    rc = main(["--db", db, "list"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "echo" in out
    assert "pending" in out

    rc = main(["--db", db, "status", "1"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "cli" in out or "message" in out

    rc = main(["--db", db, "cancel", "1"])
    assert rc == 0
    assert "cancelled" in capsys.readouterr().out

    rc = main(["--db", db, "cancel", "1"])
    assert rc == 1

    rc = main(["--db", db, "status", "999"])
    assert rc == 1


def test_cli_stats_and_handlers(db_path, capsys):
    db = str(db_path)
    main(["--db", db, "submit", "echo", "-p", "{}"])
    rc = main(["--db", db, "stats"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "pending" in out
    assert "total" in out
    # table format shows count column
    assert "1" in out

    rc = main(["--db", db, "handlers"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "echo" in out
    assert "sleep" in out
    assert "fail" in out


def test_cli_work_processes_job(db_path, capsys):
    db = str(db_path)
    main(["--db", db, "submit", "echo", "-p", '{"message":"work"}'])
    rc = main(["--db", db, "work", "--max-jobs", "1", "--poll-interval", "0.05"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "processing 1 job" in out

    with JobQueue(db) as q:
        job = q.get(1)
        assert job is not None
        assert job.status == JobStatus.SUCCEEDED


def test_cli_module_entrypoint(db_path):
    """Ensure python -m queueue.cli works when installed in path."""
    # Invoke main via subprocess with PYTHONPATH=src
    root = Path(__file__).resolve().parents[1]
    env_pythonpath = str(root / "src")
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "queueue.cli",
            "--db",
            str(db_path),
            "submit",
            "echo",
            "-p",
            "{}",
        ],
        capture_output=True,
        text=True,
        env={**dict(**__import__("os").environ), "PYTHONPATH": env_pythonpath},
        check=False,
    )
    assert result.returncode == 0
    assert "enqueued job" in result.stdout


def test_cli_stats_table(db_path, capsys):
    from queueue.cli import main
    from queueue.queue import JobQueue

    db = str(db_path)
    with JobQueue(db) as q:
        q.enqueue("echo", {}, key="p")
        j = q.enqueue("echo", {}, key="s")
        c = q.claim("w")
        q.complete(c.id, "w", "ok", claim_token=c.claim_token)

    assert main(["--db", db, "stats"]) == 0
    out = capsys.readouterr().out
    assert "pending" in out
    assert "succeeded" in out
    assert "total" in out
    assert "pct" in out

    assert main(["--db", db, "stats", "--json"]) == 0
    jout = capsys.readouterr().out
    assert '"pending"' in jout
    assert '"total"' in jout
