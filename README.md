# queueue

A small, reliable **SQLite-backed job queue** for Python.

Workers claim pending jobs atomically, run registered handlers in **isolated child processes** with **per-job timeouts** and **configurable retries**, and shut down gracefully without losing work or double-finalizing the same job.

## Features

| Feature | Description |
|--------|-------------|
| **Enqueue** | Submit jobs with type, JSON payload, max retries, timeout, optional delay |
| **Unique keys** | Every job has a permanent key; re-submitting the same key never creates a duplicate or redrives a finished job |
| **Priority** | Integer priority; higher values are claimed first (FIFO within a priority) |
| **Atomic claim** | `BEGIN IMMEDIATE` + status check so only one worker owns a job |
| **Retries** | Failed jobs return to `pending` until attempts are exhausted |
| **Per-job timeout** | Handler runs in a spawn child process; timeout SIGTERM/SIGKILL + reap |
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
- **At-most-once finalization** — `complete` / `fail` / `release` require matching **`worker_id` and `claim_token`**. After stale recovery or `requeue_by_worker` issues a new token, a dead worker cannot double-complete or corrupt state.
- **At-least-once handler execution on crash** — if a worker dies mid-job, the job is requeued (`requeue_stale` / supervisor `requeue_by_worker`) and another worker may run the handler again. Handlers must be idempotent for external side effects.
- **Timeout kills the handler process** — on timeout the child process group is SIGTERM'd then SIGKILL'd and reaped; then normal fail/retry policy applies (no hung in-process thread left running).
- **Crash safety** — workers heartbeat while processing; expired leases requeue to `pending` with claim-token fencing (`--stale-after`, default 30s for both `work` and `supervise`).
- **Supervised pools** — `queueue supervise -n N` restarts dead workers and requeues their in-flight jobs immediately via `requeue_by_worker`; shutdown SIGTERMs the pool then SIGKILLs stragglers (no orphans).
- **`worker_id` uniqueness** — each live worker process must use a distinct `worker_id`. The supervisor requeues *all* running jobs for a dead id; two live processes sharing an id can requeue each other's work. Defaults are unique (`hostname` + UUID); under `supervise`, each slot gets `{prefix}-w{i}`.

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
If `$QUEUEUE_DB_BASE` is set, `--db` paths are resolved under that directory (path escape is rejected).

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
        key="resize:/tmp/a.png",  # permanent unique key; re-submit returns same job
        priority=5,               # higher claimed first
        max_retries=3,
        timeout_seconds=30,
        on_duplicate="return_existing",  # or "error" → DuplicateJobError
    )
    print(job.id, job.key, job.status)

with Worker(
    "queueue.db",
    handler_modules=["mypkg.jobs"],  # required for custom handlers in spawn children
) as worker:
    worker.install_signal_handlers()  # SIGINT / SIGTERM
    worker.run()  # until shutdown
    # worker.run(stop_when_empty=True)  # exit when queue has nothing to claim
    # worker.run(max_jobs=10)

# Or supervise a process pool:
from queueue import Supervisor

sup = Supervisor("queueue.db", num_workers=4, handler_modules=["mypkg.jobs"])
sup.run()  # SIGINT/SIGTERM stops all workers cleanly
```

### Permanent job keys (no automatic redrive)

Every job row keeps a unique `key` for its lifetime, including after `succeeded` / `failed` / `cancelled`. Re-submitting the same key:

- **never** creates a second row
- **never** redrives or re-runs a finished job

To run again, use a **new key**, or **purge** the old row and re-submit. With `on_duplicate="error"` (CLI: `--fail-if-exists`), a duplicate key raises / exits non-zero instead of returning the existing job.

### CLI ↔ Python API map

| CLI | Python API | Notes |
|-----|------------|--------|
| `queueue submit TYPE` | `JobQueue.enqueue(job_type, …)` | Same operation |
| `-p` / `--payload` | `payload=` | JSON object |
| `-k` / `--key` | `key=` | Optional; UUID if omitted |
| `--priority` | `priority=` | Higher claimed first |
| `--max-retries` | `max_retries=` | Extra attempts after first failure |
| `--timeout` | `timeout_seconds=` | Per-job handler timeout (seconds) |
| `--delay` | `delay_seconds=` | Delay before job is available |
| `--fail-if-exists` | `on_duplicate="error"` | Default CLI/API: return existing (`return_existing`) |
| `queueue work` | `Worker(…).run(…)` | Poll / claim / execute loop |
| `--worker-id` | `worker_id=` | Must be unique per live process |
| `--poll-interval` | `poll_interval=` | Idle sleep between polls |
| `--max-jobs` | `max_jobs=` | Exit after N processed jobs |
| `--stale-after` | `stale_after_seconds=` | Lease expiry for reclaim (default 30) |
| `--no-recover` | `recover_stale=False` | Disable stale requeue in worker |
| `--handlers-module` | `handler_modules=[…]` | Import path(s) for `@register` (repeatable / list) |
| `work --stop-when-empty` | `Worker.run(stop_when_empty=True)` | Exit when a poll finds no claimable job |
| `queueue supervise -n N` | `Supervisor(…, num_workers=N)` | Process pool + restart |

### Built-in handlers

| Type | Behavior |
|------|----------|
| `echo` | Returns `payload["message"]` or the whole payload |
| `sleep` | Sleeps `payload["seconds"]` (default 1) |
| `fail` | Raises `RuntimeError` (for testing retries) |

Register your own with `@register("my_type")` in a module loaded via `--handlers-module` / `handler_modules`.

## CLI reference

```
queueue [--db PATH] submit TYPE [-p JSON] [-k KEY] [--priority N] [--fail-if-exists]
                                    [--max-retries N] [--timeout SEC] [--delay SEC]
queueue [--db PATH] list [--status STATUS] [--limit N] [-v]
queueue [--db PATH] status JOB_ID [--stats]
queueue [--db PATH] cancel JOB_ID
queueue [--db PATH] purge [--status STATUS] [--all] [--include-running] [-y]
queueue [--db PATH] stats [--json] [--pretty]
queueue [--db PATH] work [--worker-id ID] [--poll-interval SEC] [--max-jobs N]
                         [--stale-after SEC] [--no-recover]
                         [--handlers-module MODULE]… [-v]
queueue [--db PATH] supervise [-n N] [--poll-interval SEC] [--stale-after SEC]
                              [--restart-delay SEC] [--max-restarts N]
                              [--shutdown-timeout SEC] [--monitor-interval SEC]
                              [--worker-id-prefix PREFIX] [--no-recover]
                              [--handlers-module MODULE]… [-v]
queueue [--db PATH] handlers
```

## Process-isolated handlers

Handlers do **not** run on the worker’s main thread. Each claimed job is executed in a **spawn** child process:

1. Worker claims the job (`worker_id` + fresh `claim_token`) and starts a heartbeat thread.
2. Child process loads built-ins + any `--handlers-module` / `handler_modules`, runs the handler, and returns a serializable result.
3. On success → `complete(…, worker_id, claim_token=…)`. On failure → `fail(…)` with the same fence (retry to `pending` or terminal `failed`).
4. On **timeout** → child process group is **SIGTERM**, then **SIGKILL**, then reaped; then normal fail/retry policy applies. No orphan handler process; no second worker racing a hung in-process thread.

Because spawn starts a clean interpreter, **parent-process `@register` is not inherited**. Always pass handler modules explicitly:

```bash
queueue work --handlers-module mypkg.jobs
queueue supervise -n 4 --handlers-module mypkg.jobs
```

```python
Worker("queueue.db", handler_modules=["mypkg.jobs"])
Supervisor("queueue.db", num_workers=4, handler_modules=["mypkg.jobs"])
```

Handler return values must be picklable/serializable across the process boundary (JSON-friendly structures are safest).

## Trust model

- **Enqueuers are trusted like worker code.** Anyone who can write to the queue DB can invoke any registered handler with an arbitrary payload under the worker OS user.
- **Handlers run in child processes** with full OS privileges of the worker — isolation is for killability/timeouts, **not** a security sandbox.
- **DB file access = full admin** (read payloads/results, forge state).
- Load custom handlers via `--handlers-module` / `handler_modules` (required for `work` / `supervise` custom types; see above).

## Design notes

- **WAL mode** SQLite for concurrent readers/writers.
- **Explicit transactions** with `BEGIN IMMEDIATE` for claim/complete/fail/cancel/release.
- **Claim fencing** — `complete` / `fail` / `release` / `heartbeat` all require `worker_id` **and** `claim_token`.
- **Attempts** increment on claim; total tries = `max_retries + 1`.
- **Priority-aware claim** — `ORDER BY priority DESC, id ASC` among available pending jobs.
- **Migrations** — `init_db` adds new columns (e.g. `job_key`, `priority`, `claim_token`) in place; existing rows are kept.
- **`worker_id`** must be unique among live processes; supervisor recovery uses `requeue_by_worker(worker_id)`.
- **Permanent keys** — finished jobs still occupy their key until purged; no implicit redrive.

## Tests

```bash
pip install -e ".[dev]"
pytest -v
```

## License

MIT
