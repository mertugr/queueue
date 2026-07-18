"""Job queue operations backed by SQLite."""

from __future__ import annotations

import json
import re
import threading
import uuid
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Mapping, Optional, Sequence, Union

from queueue.db import (
    DEFAULT_PRIORITY,
    MAX_BULK_ENQUEUE,
    connect,
    init_db,
    _table_columns,
)
from queueue.models import DuplicateJobError, Job, JobStatus

PathLike = Union[str, Path]

# Tag rules: alphanumeric, dash, underscore, colon; max 64 chars each; max 32 tags.
_TAG_RE = re.compile(r"^[A-Za-z0-9_:-]+$")
_MAX_TAGS = 32
_MAX_TAG_LEN = 64


def _utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _normalize_tags(tags: Optional[Sequence[str]]) -> list[str]:
    """
    Normalize tag list: strip, drop empty, unique (preserve order).

    Raises ValueError for invalid tags, too many tags, or over-length tags.
    Allowed characters: alphanumeric, dash, underscore, colon.
    """
    if tags is None:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for raw in tags:
        if raw is None:
            continue
        tag = str(raw).strip()
        if not tag:
            continue
        if len(tag) > _MAX_TAG_LEN:
            raise ValueError(
                f"tag exceeds max length of {_MAX_TAG_LEN} characters: {tag!r}"
            )
        if not _TAG_RE.match(tag):
            raise ValueError(
                f"invalid tag {tag!r}: only alphanumeric, dash, underscore, "
                "and colon are allowed"
            )
        if tag in seen:
            continue
        seen.add(tag)
        out.append(tag)
    if len(out) > _MAX_TAGS:
        raise ValueError(f"at most {_MAX_TAGS} tags allowed (got {len(out)})")
    return out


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
    if "tags" in keys and row["tags"]:
        try:
            parsed = json.loads(row["tags"])
            tags = [str(t) for t in parsed] if isinstance(parsed, list) else []
        except (TypeError, ValueError, json.JSONDecodeError):
            tags = []
    else:
        tags = []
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
        tags=tags,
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
        # Per-instance cache of status counts; None means dirty / cold.
        self._stats_cache: Optional[dict[str, int]] = None

    def _invalidate_stats(self) -> None:
        """Drop cached status counts so the next stats() re-queries the DB."""
        self._stats_cache = None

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
        on_duplicate: str = "return_existing",
        tags: Optional[Sequence[str]] = None,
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

        *tags* is an optional sequence of labels (max 32; each max 64 chars;
        alphanumeric / dash / underscore / colon). Stored as a JSON array.
        """
        with self._lock:
            if not job_type:
                raise ValueError("job_type must be non-empty")
            if max_retries < 0:
                raise ValueError("max_retries must be >= 0")
            if timeout_seconds <= 0:
                raise ValueError("timeout_seconds must be > 0")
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

            tags_list = _normalize_tags(tags)
            tags_json = json.dumps(tags_list)

            if key is None:
                job_key = uuid.uuid4().hex
            else:
                job_key = str(key).strip()
                if not job_key:
                    raise ValueError("key must be non-empty")

            now = _utcnow()
            if delay_seconds > 0:
                available = datetime.now(timezone.utc).timestamp() + delay_seconds
                available_at = datetime.fromtimestamp(available, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%S.%fZ"
                )
            else:
                available_at = now

            payload_json = json.dumps(payload or {})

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
                        available_at, tags
                    ) VALUES (?, ?, ?, 'pending', ?, 0, ?, ?, ?, ?, ?, ?)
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
                        tags_json,
                    ),
                )
                job_id = cur.lastrowid
                assert job_id is not None
                row = self._conn.execute(
                    "SELECT * FROM jobs WHERE id = ?", (job_id,)
                ).fetchone()
                self._conn.execute("COMMIT")
                self._invalidate_stats()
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

    def enqueue_bulk(
        self,
        items: Sequence[Mapping[str, Any]],
        *,
        on_duplicate: Literal["return_existing", "error"] = "return_existing",
    ) -> list[Job]:
        """
        Insert many pending jobs in a single ``BEGIN IMMEDIATE`` transaction.

        Each *items* entry is a mapping with the same fields as :meth:`enqueue`
        keyword arguments:

        - required: ``job_type`` (or ``type`` as an alias)
        - optional: ``payload``, ``key``, ``priority``, ``max_retries``,
          ``timeout_seconds``, ``delay_seconds``, ``tags``

        *tags* is accepted when the ``tags`` column exists; otherwise it is
        ignored. Batch size is capped at :data:`queueue.db.MAX_BULK_ENQUEUE`.

        On ``on_duplicate="error"``, a duplicate key aborts the whole batch
        (full rollback). Empty *items* returns ``[]`` without opening a
        transaction.
        """
        with self._lock:
            if on_duplicate not in ("return_existing", "error"):
                raise ValueError(
                    "on_duplicate must be 'return_existing' or 'error'"
                )
            n = len(items)
            if n == 0:
                return []
            if n > MAX_BULK_ENQUEUE:
                raise ValueError(
                    f"bulk enqueue size {n} exceeds max of {MAX_BULK_ENQUEUE}"
                )

            # Optional tags column (other agents may add schema later).
            cols = _table_columns(self._conn, "jobs")
            has_tags = "tags" in cols

            # Pre-validate all items before holding the write lock long.
            prepared: list[tuple[Any, ...]] = []
            for i, raw in enumerate(items):
                if not isinstance(raw, Mapping):
                    raise ValueError(f"items[{i}] must be a mapping")
                job_type = raw.get("job_type", raw.get("type"))
                if not job_type or not str(job_type).strip():
                    raise ValueError(
                        f"items[{i}]: job_type (or type) must be non-empty"
                    )
                job_type = str(job_type)

                payload = raw.get("payload")
                if payload is None:
                    payload = {}
                if not isinstance(payload, dict):
                    raise ValueError(f"items[{i}]: payload must be a dict")

                max_retries = raw.get("max_retries", 3)
                try:
                    max_retries_i = int(max_retries)
                except (TypeError, ValueError) as e:
                    raise ValueError(
                        f"items[{i}]: max_retries must be an integer"
                    ) from e
                if max_retries_i < 0:
                    raise ValueError(f"items[{i}]: max_retries must be >= 0")

                timeout_seconds = raw.get("timeout_seconds", 60.0)
                try:
                    timeout_f = float(timeout_seconds)
                except (TypeError, ValueError) as e:
                    raise ValueError(
                        f"items[{i}]: timeout_seconds must be a number"
                    ) from e
                if timeout_f <= 0:
                    raise ValueError(
                        f"items[{i}]: timeout_seconds must be > 0"
                    )

                delay_seconds = raw.get("delay_seconds", 0.0)
                try:
                    delay_f = float(delay_seconds)
                except (TypeError, ValueError) as e:
                    raise ValueError(
                        f"items[{i}]: delay_seconds must be a number"
                    ) from e
                if delay_f < 0:
                    raise ValueError(
                        f"items[{i}]: delay_seconds must be >= 0"
                    )

                priority = raw.get("priority", DEFAULT_PRIORITY)
                try:
                    priority_i = int(priority)
                except (TypeError, ValueError) as e:
                    raise ValueError(
                        f"items[{i}]: priority must be an integer"
                    ) from e

                key = raw.get("key")
                if key is None:
                    job_key = uuid.uuid4().hex
                else:
                    job_key = str(key).strip()
                    if not job_key:
                        raise ValueError(
                            f"items[{i}]: key must be non-empty"
                        )

                tags_val: Optional[str] = None
                if has_tags and "tags" in raw and raw["tags"] is not None:
                    tags = raw["tags"]
                    if not isinstance(tags, (list, tuple)):
                        raise ValueError(
                            f"items[{i}]: tags must be a list of strings"
                        )
                    tags_val = json.dumps([str(t) for t in tags])

                prepared.append(
                    (
                        job_key,
                        job_type,
                        payload,
                        priority_i,
                        max_retries_i,
                        timeout_f,
                        delay_f,
                        tags_val,
                    )
                )

            results: list[Job] = []
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                for (
                    job_key,
                    job_type,
                    payload,
                    priority_i,
                    max_retries_i,
                    timeout_f,
                    delay_f,
                    tags_val,
                ) in prepared:
                    existing = self._conn.execute(
                        "SELECT * FROM jobs WHERE job_key = ?",
                        (job_key,),
                    ).fetchone()
                    if existing is not None:
                        job = _row_to_job(existing)
                        if on_duplicate == "error":
                            raise DuplicateJobError(job_key, job.id)
                        results.append(job)
                        continue

                    now = _utcnow()
                    if delay_f > 0:
                        available = (
                            datetime.now(timezone.utc).timestamp() + delay_f
                        )
                        available_at = datetime.fromtimestamp(
                            available, tz=timezone.utc
                        ).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                    else:
                        available_at = now

                    payload_json = json.dumps(payload)

                    if has_tags:
                        cur = self._conn.execute(
                            """
                            INSERT INTO jobs (
                                job_key, job_type, payload, status, priority,
                                attempts, max_retries, timeout_seconds,
                                created_at, updated_at, available_at, tags
                            ) VALUES (
                                ?, ?, ?, 'pending', ?, 0, ?, ?, ?, ?, ?, ?
                            )
                            """,
                            (
                                job_key,
                                job_type,
                                payload_json,
                                priority_i,
                                max_retries_i,
                                timeout_f,
                                now,
                                now,
                                available_at,
                                tags_val if tags_val is not None else "[]",
                            ),
                        )
                    else:
                        cur = self._conn.execute(
                            """
                            INSERT INTO jobs (
                                job_key, job_type, payload, status, priority,
                                attempts, max_retries, timeout_seconds,
                                created_at, updated_at, available_at
                            ) VALUES (
                                ?, ?, ?, 'pending', ?, 0, ?, ?, ?, ?, ?
                            )
                            """,
                            (
                                job_key,
                                job_type,
                                payload_json,
                                priority_i,
                                max_retries_i,
                                timeout_f,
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
                    assert row is not None
                    results.append(_row_to_job(row))

                self._conn.execute("COMMIT")
                self._invalidate_stats()
                return results
            except DuplicateJobError:
                try:
                    self._conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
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
        tag: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Job]:
        """
        List jobs, optionally filtered by *status* and/or a single *tag*.

        Tag filter uses SQLite ``json_each`` so membership is exact (not a
        substring match on the stored JSON text).
        """
        with self._lock:
            if limit < 1:
                raise ValueError("limit must be >= 1")
            clauses: list[str] = []
            params: list[Any] = []
            if status is not None:
                status_val = status.value if isinstance(status, JobStatus) else status
                clauses.append("status = ?")
                params.append(status_val)
            if tag is not None:
                tag_val = str(tag).strip()
                if not tag_val:
                    raise ValueError("tag must be non-empty")
                # Exact tag membership via json_each (avoids LIKE false positives).
                clauses.append(
                    "EXISTS (SELECT 1 FROM json_each(jobs.tags) WHERE value = ?)"
                )
                params.append(tag_val)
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
                status_val = status.value if isinstance(status, JobStatus) else status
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
                cur = self._conn.execute(
                    """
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
                    """,
                    (worker_id, claim_token, now, now, now, job_id),
                )
                if cur.rowcount != 1:
                    # Lost a race (should be rare under BEGIN IMMEDIATE) — retry next loop.
                    self._conn.execute("COMMIT")
                    return None

                claimed = self._conn.execute(
                    "SELECT * FROM jobs WHERE id = ?", (job_id,)
                ).fetchone()
                self._conn.execute("COMMIT")
                self._invalidate_stats()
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
                self._invalidate_stats()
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
                self._invalidate_stats()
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
                self._invalidate_stats()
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
                if ids:
                    self._invalidate_stats()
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
                self._invalidate_stats()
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
                self._invalidate_stats()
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
            if stale_after_seconds <= 0:
                raise ValueError("stale_after_seconds must be > 0")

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
                if ids:
                    self._invalidate_stats()
                return ids
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def stats(self) -> dict[str, int]:
        """Return counts keyed by status (and total).

        Results are cached per JobQueue instance until a status-changing
        mutation invalidates the cache. Callers always receive a copy.
        """
        with self._lock:
            if self._stats_cache is not None:
                return dict(self._stats_cache)
            rows = self._conn.execute(
                "SELECT status, COUNT(*) AS c FROM jobs GROUP BY status"
            ).fetchall()
            out = {s.value: 0 for s in JobStatus}
            for r in rows:
                out[r["status"]] = int(r["c"])
            out["total"] = sum(out[s.value] for s in JobStatus)
            self._stats_cache = out
            return dict(out)
