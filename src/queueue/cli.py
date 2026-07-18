"""Command-line interface for queueue."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path
from typing import Optional

from queueue import __version__
from queueue.handlers import list_handlers
from queueue.models import Job, JobStatus
from queueue.queue import JobQueue
from queueue.supervisor import Supervisor
from queueue.worker import Worker

DEFAULT_DB = os.environ.get("QUEUEUE_DB", "queueue.db")


def _fmt_job(job: Job, verbose: bool = False) -> str:
    base = (
        f"#{job.id:<6} {job.status.value:<10} type={job.job_type:<12} "
        f"key={job.key} prio={job.priority} "
        f"attempts={job.attempts}/{job.max_retries + 1} "
        f"timeout={job.timeout_seconds}s"
    )
    if not verbose:
        return base
    lines = [
        base,
        f"  key={job.key}",
        f"  priority={job.priority}",
        f"  created={job.created_at} updated={job.updated_at}",
        f"  available_at={job.available_at}",
        f"  payload={json.dumps(job.payload)}",
    ]
    if job.worker_id:
        lines.append(f"  worker_id={job.worker_id} claimed_at={job.claimed_at}")
    if job.result is not None:
        lines.append(f"  result={job.result}")
    if job.error is not None:
        lines.append(f"  error={job.error}")
    if job.tags:
        lines.append(f"  tags={','.join(job.tags)}")
    return "\n".join(lines)


def cmd_submit(args: argparse.Namespace) -> int:
    from queueue.models import DuplicateJobError

    payload = {}
    if args.payload:
        payload = json.loads(args.payload)
    on_duplicate = "error" if args.fail_if_exists else "return_existing"
    try:
        with JobQueue(args.db) as q:
            existed = (
                q.get_by_key(args.key) is not None if args.key else False
            )
            job = q.enqueue(
                args.type,
                payload,
                key=args.key,
                priority=args.priority,
                max_retries=args.max_retries,
                timeout_seconds=args.timeout,
                delay_seconds=args.delay,
                on_duplicate=on_duplicate,
                tags=args.tag or None,
            )
    except DuplicateJobError as e:
        print(str(e), file=sys.stderr)
        return 1
    except ValueError as e:
        print(str(e), file=sys.stderr)
        return 1
    action = "exists" if existed else "enqueued"
    print(
        f"{action} job #{job.id} key={job.key} "
        f"type={job.job_type} priority={job.priority} status={job.status.value}"
    )
    return 0


def cmd_submit_bulk(args: argparse.Namespace) -> int:
    """Enqueue many jobs from a JSON array (file path or stdin ``-``)."""
    from queueue.models import DuplicateJobError

    source = args.file
    try:
        if source == "-":
            raw_text = sys.stdin.read()
        else:
            raw_text = Path(source).read_text(encoding="utf-8")
        data = json.loads(raw_text)
    except FileNotFoundError:
        print(f"file not found: {source}", file=sys.stderr)
        return 1
    except json.JSONDecodeError as e:
        print(f"invalid JSON: {e}", file=sys.stderr)
        return 1
    except OSError as e:
        print(f"cannot read {source}: {e}", file=sys.stderr)
        return 1

    if not isinstance(data, list):
        print("expected a JSON array of job objects", file=sys.stderr)
        return 1

    on_duplicate = "error" if args.fail_if_exists else "return_existing"
    try:
        with JobQueue(args.db) as q:
            before = q.count()
            jobs = q.enqueue_bulk(data, on_duplicate=on_duplicate)
            after = q.count()
    except DuplicateJobError as e:
        print(str(e), file=sys.stderr)
        return 1
    except ValueError as e:
        print(str(e), file=sys.stderr)
        return 1

    created = after - before
    existing = len(jobs) - created
    print(
        f"bulk: {len(jobs)} returned "
        f"({created} enqueued, {existing} existing)"
    )
    if args.verbose:
        for job in jobs:
            print(_fmt_job(job, verbose=False))
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    status: Optional[str] = args.status
    with JobQueue(args.db) as q:
        jobs = q.list_jobs(status=status, limit=args.limit)
        if not jobs:
            print("(no jobs)")
            return 0
        for job in jobs:
            print(_fmt_job(job, verbose=args.verbose))
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    with JobQueue(args.db) as q:
        job = q.get(args.job_id)
        if job is None:
            print(f"job #{args.job_id} not found", file=sys.stderr)
            return 1
        print(_fmt_job(job, verbose=True))
        if args.stats:
            print("--- queue stats ---")
            for k, v in q.stats().items():
                print(f"  {k}: {v}")
    return 0


def cmd_cancel(args: argparse.Namespace) -> int:
    with JobQueue(args.db) as q:
        job = q.cancel(args.job_id)
        if job is None:
            existing = q.get(args.job_id)
            if existing is None:
                print(f"job #{args.job_id} not found", file=sys.stderr)
            else:
                print(
                    f"cannot cancel job #{args.job_id} "
                    f"(status={existing.status.value}; only pending jobs can be cancelled)",
                    file=sys.stderr,
                )
            return 1
        print(f"cancelled job #{job.id}")
    return 0


def cmd_stats(args: argparse.Namespace) -> int:
    """Report job counts by status (and total)."""
    with JobQueue(args.db) as q:
        stats = q.stats()

    # Stable status order, then total last.
    order = [s.value for s in JobStatus] + ["total"]
    if args.json:
        import json as _json

        # Preserve key order for readability
        payload = {k: int(stats.get(k, 0)) for k in order}
        print(_json.dumps(payload, indent=2 if args.pretty else None))
        return 0

    total = int(stats.get("total", 0))
    print(f"queue stats  db={args.db}")
    print(f"{'status':<12} {'count':>10} {'pct':>8}")
    print("-" * 32)
    for key in order:
        if key == "total":
            continue
        count = int(stats.get(key, 0))
        pct = (100.0 * count / total) if total else 0.0
        print(f"{key:<12} {count:>10} {pct:>7.1f}%")
    print("-" * 32)
    print(f"{'total':<12} {total:>10}")
    return 0


def cmd_purge(args: argparse.Namespace) -> int:
    """Delete finished (or selected) jobs from the database."""
    if args.all and args.status:
        print("use either --all or --status, not both", file=sys.stderr)
        return 2

    if args.all:
        statuses = [
            JobStatus.PENDING,
            JobStatus.SUCCEEDED,
            JobStatus.FAILED,
            JobStatus.CANCELLED,
        ]
        if args.include_running:
            statuses.append(JobStatus.RUNNING)
    elif args.status:
        statuses = [JobStatus(s) for s in args.status]
    else:
        # Safe default: historical / terminal cleanup only
        statuses = None

    # Safety: destructive ops that touch live queue need --yes
    dangerous = False
    if args.all:
        dangerous = True
    elif args.status:
        dangerous = any(
            s in ("pending", "running") for s in args.status
        )
    if dangerous and not args.yes:
        print(
            "refusing destructive purge without --yes "
            "(pending/running/--all require confirmation)",
            file=sys.stderr,
        )
        return 2

    try:
        with JobQueue(args.db) as q:
            result = q.purge(
                statuses=statuses,
                include_running=args.include_running,
            )
    except ValueError as e:
        print(str(e), file=sys.stderr)
        return 1

    total = result.get("total", 0)
    print(f"purged {total} job(s)")
    for k, v in result.items():
        if k == "total":
            continue
        if v:
            print(f"  {k}: {v}")
    return 0


def cmd_work(args: argparse.Namespace) -> int:
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    # Ensure built-in handlers are loaded
    import queueue.handlers  # noqa: F401

    with Worker(
        args.db,
        worker_id=args.worker_id,
        poll_interval=args.poll_interval,
        stale_after_seconds=args.stale_after,
        recover_stale=not args.no_recover,
        handler_modules=args.handlers_module or [],
    ) as worker:
        worker.install_signal_handlers()
        processed = worker.run(max_jobs=args.max_jobs)
    print(f"worker exited after processing {processed} job(s)")
    return 0



def cmd_supervise(args: argparse.Namespace) -> int:
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    import queueue.handlers  # noqa: F401

    supervisor = Supervisor(
        args.db,
        num_workers=args.workers,
        poll_interval=args.poll_interval,
        stale_after_seconds=args.stale_after,
        recover_stale=not args.no_recover,
        restart_delay=args.restart_delay,
        max_restarts=args.max_restarts,
        shutdown_timeout=args.shutdown_timeout,
        monitor_interval=args.monitor_interval,
        worker_id_prefix=args.worker_id_prefix,
        handler_modules=args.handlers_module or [],
    )
    print(
        f"supervising {args.workers} worker(s) on {args.db} "
        f"(Ctrl+C for graceful shutdown)",
        flush=True,
    )
    supervisor.run()
    print("supervisor exited", flush=True)
    return 0


def cmd_handlers(_args: argparse.Namespace) -> int:
    import queueue.handlers  # noqa: F401

    names = list_handlers()
    if not names:
        print("(no handlers)")
    for name in names:
        print(name)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="queueue",
        description="SQLite-backed job queue — submit, inspect, cancel, purge, work, and supervise jobs.",
    )
    parser.add_argument("--version", action="version", version=f"queueue {__version__}")
    parser.add_argument(
        "--db",
        default=DEFAULT_DB,
        help=f"path to SQLite database (default: {DEFAULT_DB} or $QUEUEUE_DB)",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    p_submit = sub.add_parser("submit", help="enqueue a new job")
    p_submit.add_argument("type", help="job type (handler name)")
    p_submit.add_argument(
        "--payload",
        "-p",
        default="{}",
        help='JSON payload object (default: "{}")',
    )
    p_submit.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="extra attempts after the first failure (default: 3)",
    )
    p_submit.add_argument(
        "--timeout",
        type=float,
        default=60.0,
        help="per-job timeout in seconds (default: 60)",
    )
    p_submit.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help="delay before job becomes available (seconds)",
    )
    p_submit.add_argument(
        "--key",
        "-k",
        default=None,
        help="unique job key (idempotent submit; auto-generated if omitted)",
    )
    p_submit.add_argument(
        "--priority",
        type=int,
        default=0,
        help="job priority; higher values are claimed first (default: 0)",
    )
    p_submit.add_argument(
        "--fail-if-exists",
        action="store_true",
        help="exit with error if a job with the same key already exists",
    )
    p_submit.add_argument(
        "--tag",
        action="append",
        default=[],
        metavar="TAG",
        help="label for the job (repeatable; alphanumeric/dash/underscore/colon)",
    )
    p_submit.set_defaults(func=cmd_submit)

    p_submit_bulk = sub.add_parser(
        "submit-bulk",
        help="enqueue many jobs from a JSON array file (or stdin with -)",
    )
    p_submit_bulk.add_argument(
        "file",
        help='path to JSON array file, or "-" to read from stdin',
    )
    p_submit_bulk.add_argument(
        "--fail-if-exists",
        action="store_true",
        help="abort the whole batch if any job key already exists",
    )
    p_submit_bulk.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="print each returned job",
    )
    p_submit_bulk.set_defaults(func=cmd_submit_bulk)

    p_list = sub.add_parser("list", help="list jobs")
    p_list.add_argument(
        "--status",
        choices=[s.value for s in JobStatus],
        help="filter by status",
    )
    p_list.add_argument("--limit", type=int, default=50)
    p_list.add_argument("--verbose", "-v", action="store_true")
    p_list.set_defaults(func=cmd_list)

    p_status = sub.add_parser("status", help="show one job (and optional queue stats)")
    p_status.add_argument("job_id", type=int)
    p_status.add_argument("--stats", action="store_true", help="also print queue stats")
    p_status.set_defaults(func=cmd_status)

    p_cancel = sub.add_parser("cancel", help="cancel a pending job")
    p_cancel.add_argument("job_id", type=int)
    p_cancel.set_defaults(func=cmd_cancel)

    p_stats = sub.add_parser(
        "stats",
        help="report job counts by status (pending/running/succeeded/failed/cancelled)",
    )
    p_stats.add_argument(
        "--json",
        action="store_true",
        help="emit counts as JSON",
    )
    p_stats.add_argument(
        "--pretty",
        action="store_true",
        help="pretty-print JSON (with --json)",
    )
    p_stats.set_defaults(func=cmd_stats)

    p_purge = sub.add_parser(
        "purge",
        help="delete jobs from the queue (default: succeeded/failed/cancelled)",
    )
    p_purge.add_argument(
        "--status",
        action="append",
        choices=[s.value for s in JobStatus],
        help="status to purge (repeatable); default is terminal statuses only",
    )
    p_purge.add_argument(
        "--all",
        action="store_true",
        help="purge pending + terminal jobs (not running unless --include-running)",
    )
    p_purge.add_argument(
        "--include-running",
        action="store_true",
        help="also delete running jobs (dangerous; requires --yes with --all/--status running)",
    )
    p_purge.add_argument(
        "--yes",
        "-y",
        action="store_true",
        help="confirm destructive purge of pending/running/--all",
    )
    p_purge.set_defaults(func=cmd_purge)

    p_work = sub.add_parser("work", help="run a worker process")
    p_work.add_argument("--worker-id", default=None, help="stable worker id (optional)")
    p_work.add_argument(
        "--poll-interval",
        type=float,
        default=0.5,
        help="seconds between idle polls (default: 0.5)",
    )
    p_work.add_argument(
        "--max-jobs",
        type=int,
        default=None,
        help="exit after processing this many jobs",
    )
    p_work.add_argument(
        "--stale-after",
        type=float,
        default=30.0,
        help="requeue running jobs with expired lease older than this many seconds (default: 30)",
    )
    p_work.add_argument(
        "--no-recover",
        action="store_true",
        help="do not requeue stale running jobs",
    )
    p_work.add_argument(
        "--handlers-module",
        action="append",
        default=[],
        metavar="MODULE",
        help="Python import path to load for @register handlers (repeatable)",
    )
    p_work.add_argument("--verbose", "-v", action="store_true")
    p_work.set_defaults(func=cmd_work)


    p_supervise = sub.add_parser(
        "supervise",
        help="run a supervisor that spawns and restarts a pool of worker processes",
    )
    p_supervise.add_argument(
        "-n",
        "--workers",
        type=int,
        default=2,
        help="number of worker processes (default: 2)",
    )
    p_supervise.add_argument(
        "--poll-interval",
        type=float,
        default=0.5,
        help="seconds between idle polls in each worker (default: 0.5)",
    )
    p_supervise.add_argument(
        "--stale-after",
        type=float,
        default=30.0,
        help="worker lease expiry for stale reclaim (default: 30)",
    )
    p_supervise.add_argument(
        "--no-recover",
        action="store_true",
        help="do not requeue stale running jobs inside workers",
    )
    p_supervise.add_argument(
        "--restart-delay",
        type=float,
        default=0.5,
        help="seconds to wait before restarting a crashed worker (default: 0.5)",
    )
    p_supervise.add_argument(
        "--max-restarts",
        type=int,
        default=None,
        help="max restarts per worker slot (default: unlimited)",
    )
    p_supervise.add_argument(
        "--shutdown-timeout",
        type=float,
        default=30.0,
        help="seconds to wait for workers to exit on SIGTERM before SIGKILL (default: 30)",
    )
    p_supervise.add_argument(
        "--monitor-interval",
        type=float,
        default=0.5,
        help="seconds between liveness checks (default: 0.5)",
    )
    p_supervise.add_argument(
        "--worker-id-prefix",
        default=None,
        help="prefix for stable worker ids (default: auto)",
    )
    p_supervise.add_argument(
        "--handlers-module",
        action="append",
        default=[],
        metavar="MODULE",
        help="Python import path to load in each worker for @register handlers (repeatable)",
    )
    p_supervise.add_argument("--verbose", "-v", action="store_true")
    p_supervise.set_defaults(func=cmd_supervise)

    p_handlers = sub.add_parser("handlers", help="list registered job handlers")
    p_handlers.set_defaults(func=cmd_handlers)

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    # Normalize db path
    args.db = str(Path(args.db))
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
