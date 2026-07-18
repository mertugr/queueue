"""Shared fixtures for queueue tests."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

# Project root on path so spawn children can import tests.fixtures.*
_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
os.environ["QUEUEUE_PYTHONPATH"] = str(_ROOT)

from queueue.handlers import clear_handlers
from queueue.queue import JobQueue


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "test.db"


@pytest.fixture
def queue(db_path):
    q = JobQueue(db_path)
    yield q
    q.close()


@pytest.fixture(autouse=True)
def _reset_handlers():
    """Ensure built-in handlers exist for every test."""
    clear_handlers()
    yield
    clear_handlers()
