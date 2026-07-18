"""Job models and status definitions."""

from __future__ import annotations

from dataclasses import dataclass, field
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


class DuplicateJobError(ValueError):
    """Raised when enqueue is called with a key that already exists and on_duplicate='error'."""

    def __init__(self, key: str, existing_id: int):
        self.key = key
        self.existing_id = existing_id
        super().__init__(
            f"job with key={key!r} already exists (id={existing_id})"
        )


@dataclass(frozen=True)
class Job:
    """Immutable snapshot of a job row."""

    id: int
    key: str
    job_type: str
    payload: dict[str, Any]
    status: JobStatus
    priority: int
    attempts: int
    max_retries: int
    timeout_seconds: float
    result: Optional[str]
    error: Optional[str]
    worker_id: Optional[str]
    claim_token: Optional[str]
    claimed_at: Optional[str]
    heartbeat_at: Optional[str]
    created_at: str
    updated_at: str
    available_at: str
    tags: list[str] = field(default_factory=list)

    @property
    def can_retry(self) -> bool:
        """True if another attempt is still allowed after a failure."""
        return self.attempts < self.max_retries + 1
