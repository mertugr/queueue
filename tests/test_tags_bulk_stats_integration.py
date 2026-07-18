"""Integration: tags + bulk enqueue + stats cache work together."""

from __future__ import annotations

from queueue.models import JobStatus
from queueue.queue import JobQueue


def test_bulk_enqueue_with_tags_and_stats_cache(queue: JobQueue):
    items = [
        {
            "type": "echo",
            "payload": {"i": i},
            "key": f"bulk-{i}",
            "tags": ["batch", f"g{i % 2}"],
            "priority": i % 3,
        }
        for i in range(10)
    ]
    jobs = queue.enqueue_bulk(items)
    assert len(jobs) == 10
    assert all(jobs[i].tags == ["batch", f"g{i % 2}"] for i in range(10))

    stats = queue.stats()
    assert stats["pending"] == 10
    assert stats["total"] == 10
    # warm cache — same counts
    assert queue.stats()["pending"] == 10

    even = queue.list_jobs(tag="g0", limit=50)
    assert len(even) == 5
    assert all("g0" in j.tags for j in even)

    # claim one → cache invalidates
    claimed = queue.claim("w")
    assert claimed is not None
    s2 = queue.stats()
    assert s2["running"] == 1
    assert s2["pending"] == 9

    queue.complete(
        claimed.id, "w", "ok", claim_token=claimed.claim_token
    )
    s3 = queue.stats()
    assert s3["succeeded"] == 1
    assert s3["running"] == 0


def test_bulk_duplicate_keys_stats_stable(queue: JobQueue):
    queue.enqueue_bulk(
        [{"type": "echo", "key": "only", "payload": {}}],
    )
    assert queue.stats()["total"] == 1
    again = queue.enqueue_bulk(
        [{"type": "echo", "key": "only", "payload": {"x": 1}}],
    )
    assert again[0].key == "only"
    assert queue.stats()["total"] == 1
