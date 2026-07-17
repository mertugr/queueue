"""Worker process: claim, execute, complete/fail with graceful shutdown."""

from __future__ import annotations

import concurrent.futures
import logging
import signal
import socket
import threading
import time
import traceback
import uuid
from pathlib import Path
from typing import Any, Callable, Optional, Union

from queueue.handlers import get_handler
from queueue.models import Job
from queueue.queue import JobQueue

PathLike = Union[str, Path]
logger = logging.getLogger(__name__)

# Default lease: if no heartbeat for this long, another worker may reclaim.
DEFAULT_STALE_AFTER_SECONDS = 30.0


class JobTimeoutError(TimeoutError):
    """Raised when a job exceeds its timeout_seconds."""


class Worker:
    """
    Polls the queue, claims jobs, runs registered handlers with per-job timeout.

    Crash recovery:
    - While processing, the worker heartbeats the claim lease.
    - Other workers call ``requeue_stale`` before claiming; expired leases
      return jobs to ``pending`` with a *new* claim token on the next claim.
    - Completing requires the active *claim_token*, so a dead worker cannot
      finish a job after it has been reassigned (no double completion).

    Note: if a worker dies mid-handler, the handler may run again on the
    recovering worker (at-least-once execution of the handler body). The
    queue guarantees at-most-once *finalization* (one success/failure record).
    Make side-effecting handlers idempotent when possible.

    Graceful shutdown (SIGINT/SIGTERM):
    - Stops claiming new jobs.
    - Finishes in-flight work or releases unstarted claims.
    """

    def __init__(
        self,
        db_path: PathLike,
        *,
        worker_id: Optional[str] = None,
        poll_interval: float = 0.5,
        stale_after_seconds: float = DEFAULT_STALE_AFTER_SECONDS,
        recover_stale: bool = True,
        heartbeat_interval: Optional[float] = None,
        on_job_start: Optional[Callable[[Job], None]] = None,
        on_job_end: Optional[Callable[[Job, Optional[Exception]], None]] = None,
    ):
        self.db_path = Path(db_path)
        self.worker_id = worker_id or self._default_worker_id()
        self.poll_interval = poll_interval
        self.stale_after_seconds = stale_after_seconds
        self.recover_stale = recover_stale
        # Heartbeat several times per lease window.
        self.heartbeat_interval = (
            heartbeat_interval
            if heartbeat_interval is not None
            else max(0.05, stale_after_seconds / 3.0)
        )
        self.on_job_start = on_job_start
        self.on_job_end = on_job_end

        self._queue = JobQueue(self.db_path)
        self._shutdown = False
        self._current_job: Optional[Job] = None
        self._executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=1, thread_name_prefix=f"queueue-{self.worker_id[:8]}"
        )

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

    def run_once(self) -> bool:
        """
        Claim and process at most one job.

        Returns True if a job was processed, False if none available.
        """
        if self.recover_stale:
            requeued = self._queue.requeue_stale(self.stale_after_seconds)
            if requeued:
                logger.warning(
                    "crash recovery: requeued stale jobs %s", requeued
                )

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

        If *stop_when_empty* is True, exit when a claim finds no available job
        (useful for batch drains and tests). Otherwise idle-polls forever.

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
        """Sleep in short slices so shutdown is responsive."""
        end = time.monotonic() + seconds
        while not self._shutdown and time.monotonic() < end:
            time.sleep(min(0.1, max(0.0, end - time.monotonic())))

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
            result = self._execute_with_timeout(job)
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
        except Exception as e:
            exc = e
            error_text = f"{type(e).__name__}: {e}"
            tb = traceback.format_exc()
            logger.warning("job %s failed: %s\n%s", job.id, error_text, tb)
            updated = self._queue.fail(
                job.id,
                self.worker_id,
                error=error_text,
                claim_token=job.claim_token,
            )
            if updated is None:
                logger.error(
                    "fail/requeue failed for job %s — claim fenced or ownership lost",
                    job.id,
                )
            else:
                logger.info("job %s now status=%s", job.id, updated.status.value)
        finally:
            stop_hb.set()
            hb_thread.join(timeout=2.0)
            if self.on_job_end:
                final = self._queue.get(job.id) or job
                self.on_job_end(final, exc)

    def _heartbeat_loop(self, job: Job, stop: threading.Event) -> None:
        """Keep the lease alive while the job runs; exit if ownership is lost."""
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

    def _execute_with_timeout(self, job: Job) -> Any:
        handler = get_handler(job.job_type)
        if handler is None:
            raise KeyError(f"no handler registered for job_type={job.job_type!r}")

        future = self._executor.submit(handler, job.payload)
        try:
            return future.result(timeout=job.timeout_seconds)
        except concurrent.futures.TimeoutError as e:
            future.cancel()
            raise JobTimeoutError(
                f"job {job.id} timed out after {job.timeout_seconds}s"
            ) from e

    def close(self) -> None:
        """Release resources. Call after run() returns."""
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
        self._executor.shutdown(wait=False, cancel_futures=True)
        self._queue.close()

    def __enter__(self) -> "Worker":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
