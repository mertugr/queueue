"""Tests for per-status stats caching on JobQueue."""

from __future__ import annotations

from queueue.models import JobStatus
from queueue.queue import JobQueue


class _ConnProxy:
    """Thin proxy so tests can intercept Connection.execute (C attr is read-only)."""

    def __init__(self, conn, on_execute=None):
        self._conn = conn
        self._on_execute = on_execute

    def execute(self, sql, *args, **kwargs):
        if self._on_execute is not None:
            self._on_execute(sql)
        return self._conn.execute(sql, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_enqueue_increases_pending_stats(queue: JobQueue):
    assert queue.stats()["pending"] == 0
    assert queue.stats()["total"] == 0

    queue.enqueue("echo", {"n": 1})
    s = queue.stats()
    assert s["pending"] == 1
    assert s["total"] == 1

    queue.enqueue("echo", {"n": 2})
    s = queue.stats()
    assert s["pending"] == 2
    assert s["total"] == 2


def test_stats_cache_avoids_requery(queue: JobQueue):
    """Warm cache then assert second stats() does not re-run the GROUP BY query."""
    queue.enqueue("echo", {})
    # Warm the cache
    first = queue.stats()
    assert first["pending"] == 1
    assert queue._stats_cache is not None
    cached_ref = queue._stats_cache

    group_by_count = {"n": 0}

    def on_execute(sql):
        sql_str = sql if isinstance(sql, str) else str(sql)
        upper = sql_str.upper()
        if "GROUP BY" in upper and "COUNT" in upper:
            group_by_count["n"] += 1

    real_conn = queue._conn
    queue._conn = _ConnProxy(real_conn, on_execute=on_execute)
    try:
        second = queue.stats()
        third = queue.stats()
    finally:
        queue._conn = real_conn

    assert group_by_count["n"] == 0
    assert second == first
    assert third == first
    # Same cached dict object while still warm (no re-query / rebuild)
    assert queue._stats_cache is cached_ref
    # Callers always get a copy, not the cache dict itself
    assert second is not queue._stats_cache
    assert third is not queue._stats_cache
    second["pending"] = 999
    assert queue.stats()["pending"] == 1


def test_claim_invalidates_and_updates_running(queue: JobQueue):
    queue.enqueue("echo", {})
    warm = queue.stats()
    assert warm["pending"] == 1
    assert warm["running"] == 0
    assert queue._stats_cache is not None

    claimed = queue.claim("worker-a")
    assert claimed is not None
    assert queue._stats_cache is None  # invalidated

    s = queue.stats()
    assert s["pending"] == 0
    assert s["running"] == 1
    assert s["total"] == 1


def test_complete_invalidates_and_updates_succeeded(queue: JobQueue):
    queue.enqueue("echo", {})
    claimed = queue.claim("worker-a")
    assert claimed is not None
    _ = queue.stats()
    assert queue._stats_cache is not None

    done = queue.complete(
        claimed.id, "worker-a", result="ok", claim_token=claimed.claim_token
    )
    assert done is not None
    assert done.status == JobStatus.SUCCEEDED
    assert queue._stats_cache is None

    s = queue.stats()
    assert s["running"] == 0
    assert s["succeeded"] == 1
    assert s["pending"] == 0
    assert s["total"] == 1


def test_purge_invalidates_stats_cache(queue: JobQueue):
    job = queue.enqueue("echo", {})
    claimed = queue.claim("w")
    assert claimed is not None
    queue.complete(job.id, "w", result="done", claim_token=claimed.claim_token)

    s = queue.stats()
    assert s["succeeded"] == 1
    assert queue._stats_cache is not None

    purged = queue.purge()
    assert purged["total"] == 1
    assert queue._stats_cache is None

    s = queue.stats()
    assert s["succeeded"] == 0
    assert s["total"] == 0


def test_fail_and_release_invalidate(queue: JobQueue):
    # fail -> requeue to pending
    queue.enqueue("echo", {}, max_retries=2)
    claimed = queue.claim("w")
    assert claimed is not None
    _ = queue.stats()
    failed = queue.fail(
        claimed.id, "w", error="boom", claim_token=claimed.claim_token
    )
    assert failed is not None
    assert failed.status == JobStatus.PENDING
    assert queue._stats_cache is None
    s = queue.stats()
    assert s["pending"] == 1
    assert s["running"] == 0

    # release -> pending
    claimed2 = queue.claim("w")
    assert claimed2 is not None
    _ = queue.stats()
    released = queue.release(
        claimed2.id, "w", claim_token=claimed2.claim_token
    )
    assert released is not None
    assert released.status == JobStatus.PENDING
    assert queue._stats_cache is None


def test_cancel_invalidates(queue: JobQueue):
    job = queue.enqueue("echo", {})
    _ = queue.stats()
    cancelled = queue.cancel(job.id)
    assert cancelled is not None
    assert queue._stats_cache is None
    s = queue.stats()
    assert s["cancelled"] == 1
    assert s["pending"] == 0


def test_cache_not_shared_across_instances(db_path):
    q1 = JobQueue(db_path)
    q2 = JobQueue(db_path)
    try:
        q1.enqueue("echo", {"from": "q1"})
        s1 = q1.stats()
        assert s1["pending"] == 1
        assert q1._stats_cache is not None
        # q2 has its own cold cache
        assert q2._stats_cache is None
        s2 = q2.stats()
        assert s2["pending"] == 1
        assert q2._stats_cache is not None
        assert q1._stats_cache is not q2._stats_cache
    finally:
        q1.close()
        q2.close()


def test_heartbeat_does_not_invalidate(queue: JobQueue):
    queue.enqueue("echo", {})
    claimed = queue.claim("w")
    assert claimed is not None
    s = queue.stats()
    assert s["running"] == 1
    cached_ref = queue._stats_cache

    ok = queue.heartbeat(
        claimed.id, "w", claim_token=claimed.claim_token
    )
    assert ok is True
    # Heartbeat must not drop the stats cache
    assert queue._stats_cache is not None
    assert queue._stats_cache is cached_ref
    assert queue.stats()["running"] == 1
