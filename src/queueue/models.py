"""Job models and status definitions."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Optional


class JobStatus(str, Enum):
    """Lifecycle states for a job."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @classmethod
    def terminal(cls) -> frozenset["JobStatus"]:
        return frozenset({cls.SUCCEEDED, cls.FAILED, cls.CANCELLED})

    def is_terminal(self) -> bool:
        return self in self.terminal()


@dataclass(frozen=True)
class Job:
    """Immutable snapshot of a job row."""

    id: int
    job_type: str
    payload: dict[str, Any]
    status: JobStatus
    attempts: int
    max_retries: int
    timeout_seconds: float
    result: Optional[str]
    error: Optional[str]
    worker_id: Optional[str]
    claimed_at: Optional[str]
    created_at: str
    updated_at: str
    available_at: str

    @property
    def can_retry(self) -> bool:
        """True if another attempt is still allowed after a failure."""
        return self.attempts < self.max_retries + 1
