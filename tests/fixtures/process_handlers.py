"""Handlers registered at module level for spawn-isolated worker tests."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

from queueue.handlers import register


@register("slow_signal", replace=True)
def slow_signal(payload: dict) -> str:
    """Sleep then return; optional marker file proves start."""
    marker = payload.get("started_marker")
    if marker:
        Path(marker).write_text("started")
    time.sleep(float(payload.get("seconds", 0.3)))
    return "done"


@register("count_once", replace=True)
def count_once(payload: dict) -> str:
    """Append one line to a shared counter file (process-safe-ish via O_APPEND)."""
    path = payload["counter_path"]
    # Atomic-enough for test: open append write one byte line
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, b"1\n")
    finally:
        os.close(fd)
    time.sleep(float(payload.get("sleep", 0.02)))
    return "ok"


@register("spawn_grandchild", replace=True)
def spawn_grandchild(payload: dict) -> str:
    """Start a long-lived child in the same process group, then hang."""
    subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=False,
    )
    time.sleep(60)
    return "done"


@register("count_runs", replace=True)
def count_runs(payload: dict) -> str:
    """Count runs via optional counter file; used by crash-recovery tests."""
    path = payload.get("counter_path")
    if path:
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            os.write(fd, b"1\n")
        finally:
            os.close(fd)
    return "done"
