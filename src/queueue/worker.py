"""Worker process: claim, execute, complete/fail with graceful shutdown."""

from __future__ import annotations

import importlib
import logging
import signal
import socket
import threading
import time
import traceback
import uuid
from pathlib import Path
from typing import Any, Callable, Optional, Sequence, Union

from queueue.execution import (
    HandlerProcessError,
    JobTimeoutError,
    run_handler_in_process,
    terminate_process_tree,
)
from queueue.models import Job
from queueue.queue import JobQueue

PathLike = Union[str, Path]
logger = logging.getLogger(__name__)

# Default lease: if no heartbeat for this long, another worker may reclaim.
DEFAULT_STALE_AFTER_SECONDS = 30.0

# Re-export for callers: from queueue.worker import JobTimeoutError
__all__ = ["Worker", "JobTimeoutError", "load_handler_modules", "DEFAULT_STALE_AFTER_SECONDS"]


def load_handler_modules(modules: Sequence[str]) -> None:
    """Import modules so their ``@register`` handlers are loaded in this process."""
    for name in modules:
        name = (name or "").strip()
        if not name:
            continue
        importlib.import_module(name)
        logger.info("loaded handler module %s", name)


class Worker:
    """
    Polls the queue, claims jobs, runs registered handlers with per-job timeout.

    Handlers run in an **isolated child process**. On timeout the child process
    group is SIGTERM'd then SIGKILL'd and fully reaped (no abandoned threads or
    orphan processes). After a confirmed kill, normal retry policy may apply.

    Crash recovery:
    - While processing, the worker heartbeats the claim lease.
    - Stale-lease recovery runs on a throttled interval (not every poll).
    - Completing requires the active *claim_token*, so a dead worker cannot
      finish a job after it has been reassigned (no double completion).

    Handler loading:
    - Pass *handler_modules* (import paths) so custom ``@register`` handlers
      exist in the handler child (and for registry checks in this process).
    """

    def __init__(
        self,
        db_path: PathLike,
        *,
        worker_id: Optional[str] = None,
        poll_interval: float = 0.5,
        stale_after_seconds: float = DEFAULT_STALE_AFTER_SECONDS,
        recover_stale: bool = True,
        stale_check_interval: Optional[float] = None,
        heartbeat_interval: Optional[float] = None,
        retry_delay_seconds: float = 0.0,
        handler_modules: Optional[Sequence[str]] = None,
        on_job_start: Optional[Callable[[Job], None]] = None,
        on_job_end: Optional[Callable[[Job, Optional[Exception]], None]] = None,
    ):
        self.db_path = Path(db_path)
        self.worker_id = worker_id or self._default_worker_id()
        self.poll_interval = poll_interval
        self.stale_after_seconds = stale_after_seconds
        self.recover_stale = recover_stale
        self.stale_check_interval = (
            stale_check_interval
            if stale_check_interval is not None
            else max(0.5, stale_after_seconds / 2.0)
        )
        self.heartbeat_interval = (
            heartbeat_interval
            if heartbeat_interval is not None
            else max(0.05, stale_after_seconds / 3.0)
        )
        if retry_delay_seconds < 0:
            raise ValueError("retry_delay_seconds must be >= 0")
        self.retry_delay_seconds = retry_delay_seconds
        self.handler_modules = list(handler_modules or [])
        self.on_job_start = on_job_start
        self.on_job_end = on_job_end

        if self.handler_modules:
            load_handler_modules(self.handler_modules)

        self._queue = JobQueue(self.db_path)
        self._shutdown = False
        self._current_job: Optional[Job] = None
        self._last_stale_check = 0.0
        # Active handler child (if any) for close()/kill.
        self._handler_proc = None  # type: ignore[assignment]

    @staticmethod
    def _default_worker_id() -> str:
        host = socket.gethostname()
        return f"{host}-{uuid.uuid4().hex[:12]}"

    def request_shutdown(self, *_args: Any) -> None:
        """Signal the worker to stop after the current job (or immediately if idle)."""
        logger.info("shutdown requested (worker_id=%s)", self.worker_id)
        self._shutdown = True

    def install_signal_handlers(self) -> None:
        signal.signal(signal.SIGINT, self.request_shutdown)
        signal.signal(signal.SIGTERM, self.request_shutdown)

    def _maybe_requeue_stale(self) -> None:
        if not self.recover_stale:
            return
        now = time.monotonic()
        if (now - self._last_stale_check) < self.stale_check_interval:
            return
        self._last_stale_check = now
        requeued = self._queue.requeue_stale(self.stale_after_seconds)
        if requeued:
            logger.warning("crash recovery: requeued stale jobs %s", requeued)

    def run_once(self) -> bool:
        """
        Claim and process at most one job.

        Returns True if a job was processed, False if none available.
        """
        self._maybe_requeue_stale()

        job = self._queue.claim(self.worker_id)
        if job is None:
            return False

        self._current_job = job
        try:
            if self._shutdown:
                assert job.claim_token is not None
                self._queue.release(
                    job.id, self.worker_id, claim_token=job.claim_token
                )
                logger.info("released job %s due to shutdown", job.id)
                return False
            self._process(job)
            return True
        finally:
            self._current_job = None

    def run(self, *, max_jobs: Optional[int] = None, stop_when_empty: bool = False) -> int:
        """
        Run until shutdown, *max_jobs* processed, or (optionally) empty queue.

        Returns number of jobs processed.
        """
        processed = 0
        logger.info("worker starting worker_id=%s db=%s", self.worker_id, self.db_path)

        while not self._shutdown:
            if max_jobs is not None and processed >= max_jobs:
                break
            did = self.run_once()
            if did:
                processed += 1
            else:
                if self._shutdown or stop_when_empty:
                    break
                self._interruptible_sleep(self.poll_interval)

        logger.info("worker stopped worker_id=%s processed=%s", self.worker_id, processed)
        return processed

    def _interruptible_sleep(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        while not self._shutdown and time.monotonic() < end:
            time.sleep(min(0.1, max(0.0, end - time.monotonic())))

    def _stop_heartbeat(self, stop_hb: threading.Event, hb_thread: threading.Thread) -> None:
        stop_hb.set()
        hb_thread.join(timeout=max(2.0, self.heartbeat_interval * 2))

    def _process(self, job: Job) -> None:
        if not job.claim_token:
            raise RuntimeError(f"job {job.id} missing claim_token after claim")

        logger.info(
            "processing job id=%s type=%s attempt=%s/%s timeout=%s token=%s…",
            job.id,
            job.job_type,
            job.attempts,
            job.max_retries + 1,
            job.timeout_seconds,
            job.claim_token[:8],
        )
        if self.on_job_start:
            self.on_job_start(job)

        exc: Optional[Exception] = None
        stop_hb = threading.Event()
        hb_thread = threading.Thread(
            target=self._heartbeat_loop,
            args=(job, stop_hb),
            name=f"hb-{job.id}",
            daemon=True,
        )
        hb_thread.start()
        try:
            try:
                result = self._execute_in_process(job)
            except JobTimeoutError as e:
                self._stop_heartbeat(stop_hb, hb_thread)
                exc = e
                error_text = f"{type(e).__name__}: {e}"
                logger.warning(
                    "job %s timed out — handler process killed; applying fail/retry policy",
                    job.id,
                )
                # Process is dead: safe to allow normal retry policy.
                updated = self._queue.fail(
                    job.id,
                    self.worker_id,
                    error=error_text,
                    claim_token=job.claim_token,
                )
                if updated is None:
                    logger.error("fail after timeout lost claim for job %s", job.id)
                else:
                    logger.info("job %s now status=%s", job.id, updated.status.value)
                return
            except Exception as e:
                self._stop_heartbeat(stop_hb, hb_thread)
                exc = e
                error_text = f"{type(e).__name__}: {e}"
                tb = traceback.format_exc()
                if isinstance(e, HandlerProcessError) and e.tb:
                    tb = e.tb
                # Log id/type/attempt + error only — never dump full job payload.
                logger.warning(
                    "job %s type=%s attempt=%s failed: %s\n%s",
                    job.id,
                    job.job_type,
                    job.attempts,
                    error_text,
                    tb,
                )
                updated = self._queue.fail(
                    job.id,
                    self.worker_id,
                    error=error_text,
                    claim_token=job.claim_token,
                    delay_seconds=self.retry_delay_seconds,
                )
                if updated is None:
                    logger.error(
                        "fail/requeue failed for job %s — claim fenced or ownership lost",
                        job.id,
                    )
                else:
                    logger.info("job %s now status=%s", job.id, updated.status.value)
                return

            self._stop_heartbeat(stop_hb, hb_thread)
            updated = self._queue.complete(
                job.id,
                self.worker_id,
                result,
                claim_token=job.claim_token,
            )
            if updated is None:
                logger.error(
                    "complete failed for job %s — claim fenced or ownership lost "
                    "(another worker may have recovered it)",
                    job.id,
                )
            else:
                logger.info("job %s succeeded", job.id)
        finally:
            if not stop_hb.is_set():
                self._stop_heartbeat(stop_hb, hb_thread)
            # Ensure no handler child remains.
            if self._handler_proc is not None:
                if self._handler_proc.is_alive():
                    terminate_process_tree(self._handler_proc)
                self._handler_proc = None
            if self.on_job_end:
                final = self._queue.get(job.id) or job
                self.on_job_end(final, exc)

    def _heartbeat_loop(self, job: Job, stop: threading.Event) -> None:
        assert job.claim_token is not None
        while not stop.wait(self.heartbeat_interval):
            try:
                ok = self._queue.heartbeat(
                    job.id,
                    self.worker_id,
                    claim_token=job.claim_token,
                )
            except Exception:
                logger.exception("heartbeat failed for job %s", job.id)
                return
            if not ok:
                logger.warning(
                    "lost claim on job %s during heartbeat — stopping heartbeats",
                    job.id,
                )
                return

    def _execute_in_process(self, job: Job) -> Any:
        """Run handler in a child process; kill process tree on timeout."""
        import queueue.handlers  # noqa: F401
        from queueue.handlers import get_handler

        if get_handler(job.job_type) is None and not self.handler_modules:
            raise KeyError(f"no handler registered for job_type={job.job_type!r}")

        holder: list = []
        try:
            return run_handler_in_process(
                job.job_type,
                job.payload,
                timeout_seconds=job.timeout_seconds,
                handler_modules=self.handler_modules,
                proc_holder=holder,
            )
        finally:
            self._handler_proc = holder[0] if holder else None
            # Clear reference after run_handler_in_process returns (proc reaped).
            if self._handler_proc is not None and not self._handler_proc.is_alive():
                self._handler_proc = None

    def close(self) -> None:
        """Release resources. Kill any in-flight handler child."""
        if self._handler_proc is not None and self._handler_proc.is_alive():
            terminate_process_tree(self._handler_proc)
            self._handler_proc = None
        if self._current_job is not None:
            try:
                token = self._current_job.claim_token
                if token:
                    self._queue.release(
                        self._current_job.id,
                        self.worker_id,
                        claim_token=token,
                    )
            except Exception:
                logger.exception("failed to release job on close")
            self._current_job = None
        self._queue.close()

    def __enter__(self) -> "Worker":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
