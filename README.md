# queueue

A small, reliable **SQLite-backed job queue** for Python.

Workers claim pending jobs atomically, run registered handlers with **per-job timeouts** and **configurable retries**, and shut down gracefully without losing work or double-running the same job.

## Features

| Feature | Description |
|--------|-------------|
| **Enqueue** | Submit jobs with type, JSON payload, max retries, timeout, optional delay |
| **Unique keys** | Every job has a key; re-submitting the same key never creates a duplicate |
| **Priority** | Integer priority; higher values are claimed first (FIFO within a priority) |
| **Tags** | Optional labels on jobs (`enqueue(..., tags=[...])` / `submit --tag X`); filter with `list_jobs(tag=...)` |
| **Atomic claim** | `BEGIN IMMEDIATE` + status check so only one worker owns a job |
| **Retries** | Failed jobs return to `pending` until attempts are exhausted |
| **Per-job timeout** | Handler runs in a thread pool with `future.result(timeout=…)` |
| **Cancel** | Cancel pending jobs via API or CLI |
| **Purge** | Delete terminal (or selected) jobs to clean the database |
| **Graceful shutdown** | Stop claiming; finish in-flight work; release unprocessed claims |
| **Crash recovery** | Heartbeat leases + claim tokens; dead workers' jobs are reclaimed once |
| **Supervisor** | Spawn N worker processes, restart crashes, clean multi-worker shutdown |
| **CLI** | `submit`, `list`, `status`, `cancel`, `stats`, `purge`, `work`, `supervise`, `handlers` |

### Job lifecycle

```
pending ──claim──► running ──complete──► succeeded
                      │
                      ├──fail (retries left)──► pending
                      ├──fail (exhausted)───► failed
                      └──release (shutdown)─► pending

pending ──cancel──► cancelled
```

**Safety guarantees**

- **Never lose a job on graceful shutdown** — unprocessed claims are released to `pending`; in-flight jobs are allowed to finish.
- **Never run twice under normal operation** — claim is exclusive; complete/fail require matching `worker_id`.
- **Crash safety** — workers heartbeat while processing; expired leases requeue to `pending` with claim-token fencing so a dead worker cannot double-complete (`--stale-after`, default 30s for both `work` and `supervise`).
- **Supervised pools** — `queueue supervise -n N` restarts dead workers and requeues their in-flight jobs immediately; shutdown SIGTERMs the pool then SIGKILLs stragglers (no orphans).

## Install

```bash
# from the repo root
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Requires **Python 3.10+**. No runtime dependencies beyond the stdlib.

## Quick start

```bash
# Submit a job (built-in "echo" handler)
queueue submit echo -p '{"message":"hello"}'
queueue submit echo -k order-42 -p '{"message":"hello"}'  # idempotent by key
queueue submit echo -k urgent --priority 10 -p '{"message":"soon"}'
queueue submit echo --tag batch --tag nightly -p '{"message":"tagged"}'

# List jobs
queueue list
queueue list --status pending -v

# Inspect one job
queueue status 1 --stats

# Job counts by status
queueue stats
queueue stats --json --pretty

# Cancel a pending job
queueue cancel 1

# Purge finished jobs (succeeded/failed/cancelled)
queueue purge
queueue purge --status failed
queueue purge --all --yes

# Run a worker (Ctrl+C for graceful shutdown)
queueue work --max-jobs 10

# Or leave it running
queueue work --poll-interval 0.5

# Supervise a pool of 4 workers (restart on crash; Ctrl+C stops all cleanly)
queueue supervise -n 4
```

Database path defaults to `queueue.db` in the current directory, or `$QUEUEUE_DB`.

```bash
queueue --db /tmp/myqueue.db submit echo -p '{}'
```

## Python API

```python
from queueue import JobQueue, Worker
from queueue.handlers import register

@register("resize_image")
def resize_image(payload: dict):
    path = payload["path"]
    # ... do work ...
    return {"path": path, "ok": True}

with JobQueue("queueue.db") as q:
    job = q.enqueue(
        "resize_image",
        {"path": "/tmp/a.png"},
        key="resize:/tmp/a.png",  # unique; re-submit returns same job
        priority=5,               # higher claimed first
        max_retries=3,
        timeout_seconds=30,
    )
    print(job.id, job.key, job.status)

with Worker("queueue.db") as worker:
    worker.install_signal_handlers()  # SIGINT / SIGTERM
    worker.run()  # until shutdown

# Or supervise a process pool:
from queueue import Supervisor

sup = Supervisor("queueue.db", num_workers=4)
sup.run()  # SIGINT/SIGTERM stops all workers cleanly
```

### Built-in handlers

| Type | Behavior |
|------|----------|
| `echo` | Returns `payload["message"]` or the whole payload |
| `sleep` | Sleeps `payload["seconds"]` (default 1) |
| `fail` | Raises `RuntimeError` (for testing retries) |

Register your own with `@register("my_type")`.

## CLI reference

```
queueue [--db PATH] submit TYPE [-p JSON] [-k KEY] [--priority N] [--tag TAG]
                                    [--fail-if-exists] [--max-retries N] [--timeout SEC] [--delay SEC]
queueue [--db PATH] list [--status STATUS] [--limit N] [-v]
queueue [--db PATH] status JOB_ID [--stats]
queueue [--db PATH] cancel JOB_ID
queueue [--db PATH] purge [--status STATUS] [--all] [--include-running] [-y]
queueue [--db PATH] stats
queueue [--db PATH] work [--worker-id ID] [--poll-interval SEC] [--max-jobs N]
                         [--stale-after SEC] [--no-recover] [-v]
queueue [--db PATH] supervise [-n N] [--poll-interval SEC] [--stale-after SEC]
                              [--restart-delay SEC] [--max-restarts N]
                              [--shutdown-timeout SEC] [--monitor-interval SEC]
                              [--worker-id-prefix PREFIX] [--no-recover] [-v]
queueue [--db PATH] handlers
```

## Trust model

- **Enqueuers are trusted like worker code.** Anyone who can write to the queue DB can invoke any registered handler with an arbitrary payload under the worker OS user.
- **Handlers run in-process** (or in supervised child processes) with full process privileges — there is no sandbox.
- **DB file access = full admin** (read payloads/results, forge state).
- Timeouts mark a job **failed without requeue** so a second worker does not start while a hung handler thread may still be running; use a new key or purge+resubmit to retry.
- Load custom handlers in workers via ``--handlers-module mypkg.jobs`` (required for ``work`` / ``supervise``; parent-process ``@register`` is not inherited by spawn children).

## Design notes

- **WAL mode** SQLite for concurrent readers/writers.
- **Explicit transactions** with `BEGIN IMMEDIATE` for claim/complete/fail/cancel.
- **Attempts** increment on claim; total tries = `max_retries + 1`.
- **Priority-aware claim** — `ORDER BY priority DESC, id ASC` among available pending jobs.
- **Migrations** — `init_db` adds new columns (e.g. `job_key`, `priority`) in place; existing rows are kept.
- **Timeouts** use a single-thread pool executor; timed-out handlers may still run until process exit (documented limitation; see ROADMAP for process isolation).

## Tests

```bash
pip install -e ".[dev]"
pytest -v
```

## License

MIT
