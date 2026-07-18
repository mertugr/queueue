"""Job queue operations backed by SQLite."""

from __future__ import annotations

import json
import threading
import time
import uuid
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Optional, Sequence, Union

from queueue.db import (
    DEFAULT_PRIORITY,
    MAX_KEY_LENGTH,
    MAX_LIST_LIMIT,
    MAX_PAYLOAD_BYTES,
    MAX_RESULT_BYTES,
    MAX_RETRIES,
    MAX_TIMEOUT_SECONDS,
    MIN_STALE_AFTER,
    connect,
    init_db,
)
from queueue.models import DuplicateJobError, Job, JobStatus

PathLike = Union[str, Path]


def _utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _row_to_job(row: sqlite3.Row) -> Job:
    payload = json.loads(row["payload"]) if row["payload"] else {}
    # Keys may be missing only on broken/migrating rows; never expose empty.
    key = row["job_key"] if "job_key" in row.keys() else None
    if not key:
        key = f"missing-{row['id']}"
    # Missing priority only on pre-migration rows mid-upgrade; default safely.
    if "priority" in row.keys() and row["priority"] is not None:
        priority = int(row["priority"])
    else:
        priority = DEFAULT_PRIORITY
    keys = row.keys()
    claim_token = row["claim_token"] if "claim_token" in keys else None
    heartbeat_at = row["heartbeat_at"] if "heartbeat_at" in keys else None
    return Job(
        id=row["id"],
        key=key,
        job_type=row["job_type"],
        payload=payload,
        status=JobStatus(row["status"]),
        priority=priority,
        attempts=row["attempts"],
        max_retries=row["max_retries"],
        timeout_seconds=row["timeout_seconds"],
        result=row["result"],
        error=row["error"],
        worker_id=row["worker_id"],
        claim_token=claim_token,
        claimed_at=row["claimed_at"],
        heartbeat_at=heartbeat_at,
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        available_at=row["available_at"],
    )


class JobQueue:
    """SQLite-backed job queue with atomic claim and safe state transitions.

    Connection access is serialized with an RLock so one JobQueue instance may
    be shared safely between a worker main thread and its heartbeat thread.
    """

    def __init__(self, db_path: PathLike):
        self.db_path = Path(db_path)
        self._lock = threading.RLock()
        self._conn = connect(self.db_path)
        init_db(self._conn)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self) -> "JobQueue":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------------ enqueue

    def enqueue(
        self,
        job_type: str,
        payload: Optional[dict[str, Any]] = None,
        *,
        key: Optional[str] = None,
        priority: int = DEFAULT_PRIORITY,
        max_retries: int = 3,
        timeout_seconds: float = 60.0,
        delay_seconds: float = 0.0,
        on_duplicate: Literal["return_existing", "error"] = "return_existing",
    ) -> Job:
        """
        Insert a new pending job and return it.

        Every job carries a unique *key* for the lifetime of that row (including
        after it reaches a terminal status). If *key* is omitted, a UUID is
        generated. Submitting the same *key* again never creates a second row
        and does **not** redrive a finished job — use a new key (or purge the
        old row) to run again:

        - ``on_duplicate="return_existing"`` (default): return the existing job
          as-is (even if ``succeeded`` / ``failed`` / ``cancelled``).
        - ``on_duplicate="error"``: raise :class:`DuplicateJobError`.

        *priority* controls claim order: higher values are claimed before lower
        ones; ties break by lower id (FIFO within the same priority).
        """
        with self._lock:
            if not job_type:
                raise ValueError("job_type must be non-empty")
            if max_retries < 0:
                raise ValueError("max_retries must be >= 0")
            if max_retries > MAX_RETRIES:
                raise ValueError(f"max_retries must be <= {MAX_RETRIES}")
            if timeout_seconds <= 0:
                raise ValueError("timeout_seconds must be > 0")
            if timeout_seconds > MAX_TIMEOUT_SECONDS:
                raise ValueError(
                    f"timeout_seconds must be <= {MAX_TIMEOUT_SECONDS}"
                )
            if delay_seconds < 0:
                raise ValueError("delay_seconds must be >= 0")
            if on_duplicate not in ("return_existing", "error"):
                raise ValueError(
                    "on_duplicate must be 'return_existing' or 'error'"
                )
            try:
                priority_i = int(priority)
            except (TypeError, ValueError) as e:
                raise ValueError("priority must be an integer") from e

            if key is None:
                job_key = uuid.uuid4().hex
            else:
                job_key = str(key).strip()
                if not job_key:
                    raise ValueError("key must be non-empty")
                if len(job_key) > MAX_KEY_LENGTH:
                    raise ValueError(
                        f"key length must be <= {MAX_KEY_LENGTH} characters"
                    )

            now = _utcnow()
            if delay_seconds > 0:
                available = datetime.now(timezone.utc).timestamp() + delay_seconds
                available_at = datetime.fromtimestamp(available, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%S.%fZ"
                )
            else:
                available_at = now

            payload_json = json.dumps(payload or {})
            if len(payload_json.encode("utf-8")) > MAX_PAYLOAD_BYTES:
                raise ValueError(
                    f"payload exceeds max size of {MAX_PAYLOAD_BYTES} bytes"
                )

            # Atomic insert-or-detect under IMMEDIATE lock so concurrent submits
            # with the same key cannot both create a row.
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM jobs WHERE job_key = ?",
                    (job_key,),
                ).fetchone()
                if existing is not None:
                    job = _row_to_job(existing)
                    self._conn.execute("COMMIT")
                    if on_duplicate == "error":
                        raise DuplicateJobError(job_key, job.id)
                    return job

                cur = self._conn.execute(
                    """
                    INSERT INTO jobs (
                        job_key, job_type, payload, status, priority, attempts,
                        max_retries, timeout_seconds, created_at, updated_at,
                        available_at
                    ) VALUES (?, ?, ?, 'pending', ?, 0, ?, ?, ?, ?, ?)
                    """,
                    (
                        job_key,
                        job_type,
                        payload_json,
                        priority_i,
                        max_retries,
                        timeout_seconds,
                        now,
                        now,
                        available_at,
                    ),
                )
                job_id = cur.lastrowid
                assert job_id is not None
                row = self._conn.execute(
                    "SELECT * FROM jobs WHERE id = ?", (job_id,)
                ).fetchone()
                self._conn.execute("COMMIT")
                assert row is not None
                return _row_to_job(row)
            except DuplicateJobError:
                # Already committed or rolled back above; re-raise cleanly.
                raise
            except sqlite3.IntegrityError:
                # Lost a race on UNIQUE(job_key) — treat as duplicate.
                self._conn.execute("ROLLBACK")
                row = self._conn.execute(
                    "SELECT * FROM jobs WHERE job_key = ?", (job_key,)
                ).fetchone()
                if row is None:
                    raise
                job = _row_to_job(row)
                if on_duplicate == "error":
                    raise DuplicateJobError(job_key, job.id) from None
                return job
            except Exception:
                try:
                    self._conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

    # ------------------------------------------------------------------ read

    def get(self, job_id: int) -> Optional[Job]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return _row_to_job(row) if row else None

    def get_by_key(self, key: str) -> Optional[Job]:
        """Return the job with the given unique key, or None."""
        with self._lock:
            if not key or not str(key).strip():
                raise ValueError("key must be non-empty")
            row = self._conn.execute(
                "SELECT * FROM jobs WHERE job_key = ?",
                (str(key).strip(),),
            ).fetchone()
            return _row_to_job(row) if row else None

    def list_jobs(
        self,
        *,
        status: Optional[JobStatus | str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Job]:
        with self._lock:
            if limit < 1:
                raise ValueError("limit must be >= 1")
            if limit > MAX_LIST_LIMIT:
                raise ValueError(f"limit must be <= {MAX_LIST_LIMIT}")
            clauses: list[str] = []
            params: list[Any] = []
            if status is not None:
                if isinstance(status, JobStatus):
                    status_val = status.value
                else:
                    try:
                        status_val = JobStatus(status).value
                    except ValueError as e:
                        raise ValueError(f"invalid status: {status!r}") from e
                clauses.append("status = ?")
                params.append(status_val)
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            params.extend([limit, offset])
            rows = self._conn.execute(
                f"SELECT * FROM jobs {where} ORDER BY id DESC LIMIT ? OFFSET ?",
                params,
            ).fetchall()
            return [_row_to_job(r) for r in rows]

    def count(self, status: Optional[JobStatus | str] = None) -> int:
        with self._lock:
            if status is None:
                row = self._conn.execute("SELECT COUNT(*) AS c FROM jobs").fetchone()
            else:
                if isinstance(status, JobStatus):
                    status_val = status.value
                else:
                    try:
                        status_val = JobStatus(status).value
                    except ValueError as e:
                        raise ValueError(f"invalid status: {status!r}") from e
                row = self._conn.execute(
                    "SELECT COUNT(*) AS c FROM jobs WHERE status = ?", (status_val,)
                ).fetchone()
            return int(row["c"])

    # ------------------------------------------------------------------ claim

    def claim(self, worker_id: str) -> Optional[Job]:
        """
        Atomically claim the next available pending job for *worker_id*.

        Selection order:
        1. highest *priority* first
        2. lowest *id* (FIFO) among equal priorities
        only rows with ``available_at <= now`` and ``status = pending``.

        Uses BEGIN IMMEDIATE so concurrent workers serialize claim attempts.
        Only one worker wins for a given row.
        """
        with self._lock:
            if not worker_id:
                raise ValueError("worker_id must be non-empty")

            now = _utcnow()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    """
                    SELECT id FROM jobs
                    WHERE status = 'pending' AND available_at <= ?
                    ORDER BY priority DESC, id ASC
                    LIMIT 1
                    """,
                    (now,),
                ).fetchone()
                if row is None:
                    self._conn.execute("COMMIT")
                    return None

                job_id = row["id"]
                claim_token = uuid.uuid4().hex
                update_sql = """
                    UPDATE jobs
                    SET status = 'running',
                        worker_id = ?,
                        claim_token = ?,
                        claimed_at = ?,
                        heartbeat_at = ?,
                        attempts = attempts + 1,
                        updated_at = ?,
                        error = NULL
                    WHERE id = ? AND status = 'pending'
                """
                params = (worker_id, claim_token, now, now, now, job_id)
                claimed = None
                # Prefer RETURNING * (SQLite 3.35+) to avoid a second SELECT (#22).
                try:
                    cur = self._conn.execute(
                        update_sql + " RETURNING *",
                        params,
                    )
                    claimed = cur.fetchone()
                    if claimed is None:
                        # Lost a race (should be rare under BEGIN IMMEDIATE).
                        self._conn.execute("COMMIT")
                        return None
                except sqlite3.OperationalError:
                    cur = self._conn.execute(update_sql, params)
                    if cur.rowcount != 1:
                        self._conn.execute("COMMIT")
                        return None
                    claimed = self._conn.execute(
                        "SELECT * FROM jobs WHERE id = ?", (job_id,)
                    ).fetchone()

                self._conn.execute("COMMIT")
                return _row_to_job(claimed) if claimed else None
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    # ------------------------------------------------------------------ complete / fail / requeue

    def complete(
        self,
        job_id: int,
        worker_id: str,
        result: Any = None,
        *,
        claim_token: str,
    ) -> Optional[Job]:
        """
        Mark a running job as succeeded.

        Requires *worker_id* and *claim_token* from the active claim so a
        crashed worker cannot complete after the job was reclaimed.
        """
        with self._lock:
            if not claim_token:
                raise ValueError("claim_token must be non-empty")
            now = _utcnow()
            if result is None:
                result_str = None
            elif isinstance(result, str):
                result_str = result
            else:
                result_str = json.dumps(result)
            if result_str is not None and (
                len(result_str.encode("utf-8")) > MAX_RESULT_BYTES
            ):
                raise ValueError(
                    f"result exceeds max size of {MAX_RESULT_BYTES} bytes"
                )

            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'succeeded',
                        result = ?,
                        error = NULL,
                        updated_at = ?,
                        worker_id = NULL,
                        claim_token = NULL,
                        claimed_at = NULL,
                        heartbeat_at = NULL
                    WHERE id = ?
                      AND status = 'running'
                      AND worker_id = ?
                      AND claim_token = ?
                    """,
                    (result_str, now, job_id, worker_id, claim_token),
                )
                if cur.rowcount != 1:
                    self._conn.execute("COMMIT")
                    return None
                row = self._conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
                self._conn.execute("COMMIT")
                return _row_to_job(row) if row else None
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def fail(
        self,
        job_id: int,
        worker_id: str,
        error: str,
        *,
        claim_token: str,
        requeue: Optional[bool] = None,
        delay_seconds: float = 0.0,
    ) -> Optional[Job]:
        """
        Record a failure for a running job owned by *worker_id* + *claim_token*.

        If retries remain (or requeue=True), job returns to pending; otherwise failed.
        """
        with self._lock:
            if not claim_token:
                raise ValueError("claim_token must be non-empty")
            now = _utcnow()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    """
                    SELECT * FROM jobs
                    WHERE id = ? AND status = 'running'
                      AND worker_id = ? AND claim_token = ?
                    """,
                    (job_id, worker_id, claim_token),
                ).fetchone()
                if row is None:
                    self._conn.execute("COMMIT")
                    return None

                job = _row_to_job(row)
                # attempts already incremented on claim; max_retries is extra tries after first.
                # Total allowed attempts = max_retries + 1
                should_requeue = requeue if requeue is not None else (job.attempts <= job.max_retries)

                if should_requeue:
                    if delay_seconds > 0:
                        available = datetime.now(timezone.utc).timestamp() + delay_seconds
                        available_at = datetime.fromtimestamp(
                            available, tz=timezone.utc
                        ).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                    else:
                        available_at = now
                    self._conn.execute(
                        """
                        UPDATE jobs
                        SET status = 'pending',
                            error = ?,
                            updated_at = ?,
                            worker_id = NULL,
                            claim_token = NULL,
                            claimed_at = NULL,
                            heartbeat_at = NULL,
                            available_at = ?
                        WHERE id = ? AND status = 'running'
                          AND worker_id = ? AND claim_token = ?
                        """,
                        (error, now, available_at, job_id, worker_id, claim_token),
                    )
                else:
                    self._conn.execute(
                        """
                        UPDATE jobs
                        SET status = 'failed',
                            error = ?,
                            updated_at = ?,
                            worker_id = NULL,
                            claim_token = NULL,
                            claimed_at = NULL,
                            heartbeat_at = NULL
                        WHERE id = ? AND status = 'running'
                          AND worker_id = ? AND claim_token = ?
                        """,
                        (error, now, job_id, worker_id, claim_token),
                    )

                out = self._conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
                self._conn.execute("COMMIT")
                return _row_to_job(out) if out else None
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def release(self, job_id: int, worker_id: str, *, claim_token: str) -> Optional[Job]:
        """
        Return a running job to pending without counting an extra failure.

        Used for graceful shutdown: job was claimed but must not be lost and
        must not be marked failed so another worker can pick it up.
        Decrements attempts so a pure shutdown release does not burn a retry.
        Requires *claim_token* so a fenced (reclaimed) job cannot be released
        by a dead worker.
        """
        with self._lock:
            if not claim_token:
                raise ValueError("claim_token must be non-empty")
            now = _utcnow()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'pending',
                        attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END,
                        worker_id = NULL,
                        claim_token = NULL,
                        claimed_at = NULL,
                        heartbeat_at = NULL,
                        updated_at = ?,
                        available_at = ?
                    WHERE id = ? AND status = 'running'
                      AND worker_id = ? AND claim_token = ?
                    """,
                    (now, now, job_id, worker_id, claim_token),
                )
                if cur.rowcount != 1:
                    self._conn.execute("COMMIT")
                    return None
                row = self._conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
                self._conn.execute("COMMIT")
                return _row_to_job(row) if row else None
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def requeue_by_worker(self, worker_id: str) -> list[int]:
        """
        Requeue all running jobs owned by *worker_id*.

        Used when a worker process crashes: in-flight jobs must not stay
        stuck in ``running`` until the stale-claim timeout. Attempts are
        restored so the crash does not burn a retry.
        """
        with self._lock:
            if not worker_id:
                raise ValueError("worker_id must be non-empty")

            now = _utcnow()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                rows = self._conn.execute(
                    """
                    SELECT id FROM jobs
                    WHERE status = 'running' AND worker_id = ?
                    """,
                    (worker_id,),
                ).fetchall()
                ids = [int(r["id"]) for r in rows]
                if ids:
                    placeholders = ",".join("?" * len(ids))
                    self._conn.execute(
                        f"""
                        UPDATE jobs
                        SET status = 'pending',
                            attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END,
                            worker_id = NULL,
                            claim_token = NULL,
                            claimed_at = NULL,
                            heartbeat_at = NULL,
                            updated_at = ?,
                            available_at = ?,
                            error = COALESCE(error, 'requeued: worker process died')
                        WHERE id IN ({placeholders}) AND status = 'running' AND worker_id = ?
                        """,
                        [now, now, *ids, worker_id],
                    )
                self._conn.execute("COMMIT")
                return ids
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    # ------------------------------------------------------------------ cancel

    def cancel(self, job_id: int) -> Optional[Job]:
        """Cancel a pending job. Running/terminal jobs cannot be cancelled."""
        with self._lock:
            now = _utcnow()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'cancelled',
                        updated_at = ?,
                        worker_id = NULL,
                        claimed_at = NULL
                    WHERE id = ? AND status = 'pending'
                    """,
                    (now, job_id),
                )
                if cur.rowcount != 1:
                    self._conn.execute("COMMIT")
                    return None
                row = self._conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
                self._conn.execute("COMMIT")
                return _row_to_job(row) if row else None
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def purge(
        self,
        *,
        statuses: Optional[Sequence[JobStatus | str]] = None,
        include_running: bool = False,
    ) -> dict[str, int]:
        """
        Delete jobs from the queue permanently.

        By default removes only *terminal* jobs (succeeded, failed, cancelled) —
        safe historical cleanup that does not touch pending or running work.

        Args:
            statuses: If set, only delete jobs in these statuses. When omitted,
                defaults to succeeded/failed/cancelled.
            include_running: Allow deleting ``running`` jobs. Default False.
                Use only when you are sure no live worker owns those rows.

        Returns:
            Counts deleted per status, plus ``total``.
        """
        with self._lock:
            if statuses is None:
                targets = [
                    JobStatus.SUCCEEDED,
                    JobStatus.FAILED,
                    JobStatus.CANCELLED,
                ]
            else:
                targets = []
                for s in statuses:
                    st = s if isinstance(s, JobStatus) else JobStatus(str(s))
                    targets.append(st)

            if not targets:
                raise ValueError("statuses must be non-empty when provided")

            if JobStatus.RUNNING in targets and not include_running:
                raise ValueError(
                    "refusing to purge running jobs without include_running=True"
                )

            status_vals = [s.value for s in targets]
            placeholders = ",".join("?" * len(status_vals))

            self._conn.execute("BEGIN IMMEDIATE")
            try:
                rows = self._conn.execute(
                    f"""
                    SELECT status, COUNT(*) AS c FROM jobs
                    WHERE status IN ({placeholders})
                    GROUP BY status
                    """,
                    status_vals,
                ).fetchall()
                by_status = {s.value: 0 for s in targets}
                for r in rows:
                    by_status[r["status"]] = int(r["c"])

                self._conn.execute(
                    f"DELETE FROM jobs WHERE status IN ({placeholders})",
                    status_vals,
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

            by_status["total"] = sum(by_status[s.value] for s in targets)
            return by_status

    # ------------------------------------------------------------------ recovery

    def heartbeat(
        self,
        job_id: int,
        worker_id: str,
        *,
        claim_token: str,
    ) -> bool:
        """
        Refresh the lease for a running job.

        Returns True if this worker still owns the claim (token matches).
        Returns False if the job was reclaimed or is no longer running —
        the worker must stop processing and must not complete the job.
        """
        with self._lock:
            if not claim_token:
                raise ValueError("claim_token must be non-empty")
            now = _utcnow()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    """
                    UPDATE jobs
                    SET heartbeat_at = ?,
                        updated_at = ?
                    WHERE id = ?
                      AND status = 'running'
                      AND worker_id = ?
                      AND claim_token = ?
                    """,
                    (now, now, job_id, worker_id, claim_token),
                )
                ok = cur.rowcount == 1
                self._conn.execute("COMMIT")
                return ok
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def requeue_stale(self, stale_after_seconds: float = 30.0) -> list[int]:
        """
        Requeue running jobs whose lease has expired (crash recovery).

        A job is stale when its last *heartbeat_at* (or *claimed_at* if no
        heartbeat was recorded) is older than *stale_after_seconds*.

        On requeue:
        - status returns to ``pending`` so another worker can finish the work
        - *claim_token* is cleared so the dead worker cannot complete later
        - *attempts* is decremented (crash is not a job failure)
        - never creates a second row; only one claim is active at a time

        Returns the list of requeued job ids.
        """
        with self._lock:
            if stale_after_seconds < MIN_STALE_AFTER:
                raise ValueError(
                    f"stale_after_seconds must be >= {MIN_STALE_AFTER}"
                )

            cutoff_ts = datetime.now(timezone.utc).timestamp() - stale_after_seconds
            cutoff = datetime.fromtimestamp(cutoff_ts, tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%S.%fZ"
            )
            now = _utcnow()

            self._conn.execute("BEGIN IMMEDIATE")
            try:
                # Prefer heartbeat_at; fall back to claimed_at for partially migrated rows.
                rows = self._conn.execute(
                    """
                    SELECT id FROM jobs
                    WHERE status = 'running'
                      AND (
                        (heartbeat_at IS NOT NULL AND heartbeat_at < ?)
                        OR (heartbeat_at IS NULL AND claimed_at IS NOT NULL AND claimed_at < ?)
                      )
                    """,
                    (cutoff, cutoff),
                ).fetchall()
                ids = [int(r["id"]) for r in rows]
                if ids:
                    placeholders = ",".join("?" * len(ids))
                    self._conn.execute(
                        f"""
                        UPDATE jobs
                        SET status = 'pending',
                            attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END,
                            worker_id = NULL,
                            claim_token = NULL,
                            claimed_at = NULL,
                            heartbeat_at = NULL,
                            updated_at = ?,
                            available_at = ?,
                            error = 'requeued: worker lease expired (crash recovery)'
                        WHERE id IN ({placeholders}) AND status = 'running'
                        """,
                        [now, now, *ids],
                    )
                self._conn.execute("COMMIT")
                return ids
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def stats(self) -> dict[str, int]:
        """Return counts keyed by status (and total)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) AS c FROM jobs GROUP BY status"
            ).fetchall()
            out = {s.value: 0 for s in JobStatus}
            for r in rows:
                out[r["status"]] = int(r["c"])
            out["total"] = sum(out[s.value] for s in JobStatus)
            return out

    # ------------------------------------------------------------------ wait

    def wait_for(
        self,
        job_id: int,
        timeout: Optional[float] = None,
        poll_interval: float = 0.1,
    ) -> Job:
        """
        Poll until *job_id* reaches a terminal status and return the job.

        Args:
            job_id: Job to wait for.
            timeout: Maximum seconds to wait. ``None`` waits indefinitely.
            poll_interval: Seconds between ``get`` polls (default 0.1).

        Returns:
            The job snapshot in a terminal status.

        Raises:
            ValueError: If the job does not exist, or *poll_interval* is invalid.
            TimeoutError: If *timeout* elapses before a terminal status.
        """
        if poll_interval <= 0:
            raise ValueError("poll_interval must be > 0")
        if timeout is not None and timeout < 0:
            raise ValueError("timeout must be >= 0")

        deadline = None if timeout is None else (time.monotonic() + timeout)
        while True:
            job = self.get(job_id)
            if job is None:
                raise ValueError(f"job {job_id} not found")
            if job.status.is_terminal():
                return job
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(
                    f"timed out waiting for job {job_id} "
                    f"(last status={job.status.value})"
                )
            sleep_for = poll_interval
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"timed out waiting for job {job_id} "
                        f"(last status={job.status.value})"
                    )
                sleep_for = min(poll_interval, remaining)
            time.sleep(sleep_for)
