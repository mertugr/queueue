# ROADMAP

Ideas and planned work for **queueue**. Ordering is approximate priority.

## Near term

- [x] **Supervisor process pool** — spawn N workers, restart crashes, clean shutdown (`queueue supervise`).

- [ ] **Process-isolated job execution** — run handlers in a subprocess so hard timeouts can kill the worker thread/process cleanly (today, timed-out threads may linger until exit).
- [ ] **Exponential backoff on retry** — optional `backoff_base` / `backoff_max` per job or queue defaults.
- [x] **Job priorities** — integer priority column; claim order by priority DESC then id ASC.
- [ ] **Scheduled / delayed job dashboard** — richer `list` filters (`available_at`, type, time range).
- [ ] **Structured result storage** — always store JSON result + optional blob table for large outputs.

## Reliability & ops

- [x] **Heartbeat / lease renewal** — workers heartbeat; stale recovery uses `heartbeat_at` + claim-token fencing.
- [ ] **Dead-letter queue** — move exhausted failures to a DLQ table with redrive API.
- [x] **Idempotency keys** — every job has a unique key; re-submit never creates a duplicate.
- [ ] **Metrics** — Prometheus-friendly counters (enqueued, claimed, succeeded, failed, duration histograms).
- [x] **Admin CLI (partial)** — `purge` command; still TODO: `requeue`, `export`.

## Multi-worker / multi-host

- [ ] **Document SQLite multi-process limits** and recommend NFS/remote FS caveats.
- [ ] **Optional Postgres backend** — same API, swap storage for higher concurrency.
- [ ] **Horizontal worker fleet examples** — systemd unit, Docker Compose.

## Developer experience

- [ ] **Handler auto-discovery** — load plugins from entry points / a handlers package path.
- [ ] **Typing & OpenAPI-ish job schemas** — validate payloads against registered JSON Schema.
- [ ] **Async worker** — `asyncio` + thread/process offload for IO-bound fleets.
- [ ] **Web UI** — minimal local dashboard for status and cancel.

## Non-goals (for now)

- Exactly-once side effects across external systems (requires user-level idempotency).
- Distributed consensus beyond what SQLite + careful claims provide.
- Replacing Celery/RQ/Sidekiq for massive multi-tenant cloud workloads.

---

Contributions welcome — open a PR against `main` (feature work should not push directly to `main` after the initial bootstrap commit).
