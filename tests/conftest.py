"""Shared fixtures for queueue tests."""

from __future__ import annotations

import pytest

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
