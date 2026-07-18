"""Supervisor: spawn, monitor, and restart a pool of worker processes."""

from __future__ import annotations

import logging
import multiprocessing as mp
import os
import signal
import socket
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional, Sequence, Union

from queueue.queue import JobQueue

PathLike = Union[str, Path]
logger = logging.getLogger(__name__)


def _worker_entry(
    db_path: str,
    worker_id: str,
    poll_interval: float,
    stale_after_seconds: float,
    recover_stale: bool,
    handler_modules: list,
) -> None:
    """
    Entrypoint for a supervised worker child process.

    SIGINT is ignored so Ctrl+C is handled only by the supervisor, which
    then sends SIGTERM to each child for a coordinated graceful stop.
    """
    # Import inside the child so spawn/fork contexts stay clean.
    import queueue.handlers  # noqa: F401
    from queueue.worker import Worker

    signal.signal(signal.SIGINT, signal.SIG_IGN)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s[%(process)d]: %(message)s",
    )

    with Worker(
        db_path,
        worker_id=worker_id,
        poll_interval=poll_interval,
        stale_after_seconds=stale_after_seconds,
        recover_stale=recover_stale,
        handler_modules=handler_modules,
    ) as worker:
        # Graceful stop on SIGTERM from supervisor.
        signal.signal(signal.SIGTERM, worker.request_shutdown)
        worker.run()


@dataclass
class WorkerSlot:
    """One supervised worker slot (identity stable across restarts)."""

    index: int
    worker_id: str
    process: Optional[mp.Process] = None
    restarts: int = 0
    pid: Optional[int] = None
    abandoned: bool = False  # True after max_restarts exhausted


class Supervisor:
    """
    Manage a pool of N worker processes.

    - Spawns ``num_workers`` children, each running :class:`Worker`.
    - Polls liveness; restarts crashes and requeues their in-flight jobs.
    - On shutdown (SIGINT/SIGTERM): SIGTERM all children, wait up to
      ``shutdown_timeout``, then SIGKILL stragglers so no orphans remain.
    - Workers finish in-flight work on SIGTERM (or release unstarted claims),
      so jobs are not lost on a clean supervised stop.
    """

    def __init__(
        self,
        db_path: PathLike,
        *,
        num_workers: int = 2,
        poll_interval: float = 0.5,
        stale_after_seconds: float = 30.0,
        recover_stale: bool = True,
        restart_delay: float = 0.5,
        max_restarts: Optional[int] = None,
        shutdown_timeout: float = 30.0,
        monitor_interval: float = 0.5,
        worker_id_prefix: Optional[str] = None,
        handler_modules: Optional[Sequence[str]] = None,
        ctx: Optional[mp.context.BaseContext] = None,
    ):
        if num_workers < 1:
            raise ValueError("num_workers must be >= 1")
        if restart_delay < 0:
            raise ValueError("restart_delay must be >= 0")
        if shutdown_timeout <= 0:
            raise ValueError("shutdown_timeout must be > 0")
        if monitor_interval <= 0:
            raise ValueError("monitor_interval must be > 0")
        if max_restarts is not None and max_restarts < 0:
            raise ValueError("max_restarts must be >= 0")

        self.db_path = Path(db_path).resolve()
        self.num_workers = num_workers
        self.poll_interval = poll_interval
        self.stale_after_seconds = stale_after_seconds
        self.recover_stale = recover_stale
        self.restart_delay = restart_delay
        self.max_restarts = max_restarts
        self.shutdown_timeout = shutdown_timeout
        self.monitor_interval = monitor_interval
        self.worker_id_prefix = worker_id_prefix or self._default_prefix()
        self.handler_modules = list(handler_modules or [])
        # Prefer spawn for isolation (default on macOS; explicit everywhere).
        self._ctx = ctx or mp.get_context("spawn")

        self._slots: list[WorkerSlot] = []
        self._shutdown = False
        self._started = False

    @staticmethod
    def _default_prefix() -> str:
        host = socket.gethostname().split(".")[0]
        return f"sup-{host}-{uuid.uuid4().hex[:8]}"

    def request_shutdown(self, *_args: object) -> None:
        """Begin coordinated shutdown (idempotent)."""
        if not self._shutdown:
            logger.info("supervisor shutdown requested")
        self._shutdown = True

    def install_signal_handlers(self) -> bool:
        """
        Install SIGINT/SIGTERM handlers. Must be called from the main thread.

        Returns True if handlers were installed, False if signals are unavailable
        in this thread (e.g. tests driving the supervisor from a worker thread).
        """
        try:
            signal.signal(signal.SIGINT, self.request_shutdown)
            signal.signal(signal.SIGTERM, self.request_shutdown)
            return True
        except ValueError:
            # "signal only works in main thread of the main interpreter"
            logger.warning(
                "signal handlers not installed (not running in main thread); "
                "call request_shutdown() / stop() explicitly"
            )
            return False

    @property
    def slots(self) -> list[WorkerSlot]:
        return list(self._slots)

    def alive_count(self) -> int:
        return sum(1 for s in self._slots if s.process is not None and s.process.is_alive())

    def _spawn_slot(self, slot: WorkerSlot) -> None:
        proc = self._ctx.Process(
            target=_worker_entry,
            name=f"queueue-worker-{slot.index}",
            args=(
                str(self.db_path),
                slot.worker_id,
                self.poll_interval,
                self.stale_after_seconds,
                self.recover_stale,
                self.handler_modules,
            ),
            daemon=False,  # non-daemon so we can join cleanly; we kill on timeout
        )
        proc.start()
        slot.process = proc
        slot.pid = proc.pid
        logger.info(
            "spawned worker slot=%s worker_id=%s pid=%s restarts=%s",
            slot.index,
            slot.worker_id,
            slot.pid,
            slot.restarts,
        )

    def start(self) -> None:
        """Create slots and spawn the initial worker pool."""
        if self._started:
            raise RuntimeError("supervisor already started")
        self._started = True
        self._slots = [
            WorkerSlot(
                index=i,
                worker_id=f"{self.worker_id_prefix}-w{i}",
            )
            for i in range(self.num_workers)
        ]
        for slot in self._slots:
            self._spawn_slot(slot)

    def _requeue_dead_worker_jobs(self, worker_id: str) -> None:
        try:
            with JobQueue(self.db_path) as q:
                ids = q.requeue_by_worker(worker_id)
            if ids:
                logger.warning(
                    "requeued %s in-flight job(s) for dead worker_id=%s: %s",
                    len(ids),
                    worker_id,
                    ids,
                )
        except Exception:
            logger.exception(
                "failed to requeue jobs for dead worker_id=%s", worker_id
            )

    def _handle_dead_slot(self, slot: WorkerSlot) -> None:
        proc = slot.process
        exitcode = proc.exitcode if proc is not None else None
        old_pid = slot.pid
        logger.warning(
            "worker died slot=%s worker_id=%s pid=%s exitcode=%s",
            slot.index,
            slot.worker_id,
            old_pid,
            exitcode,
        )
        # Free any jobs left running under this worker identity.
        self._requeue_dead_worker_jobs(slot.worker_id)

        if proc is not None:
            proc.join(timeout=1.0)
        slot.process = None
        slot.pid = None

        if self._shutdown:
            return

        if self.max_restarts is not None and slot.restarts >= self.max_restarts:
            slot.abandoned = True
            logger.error(
                "slot=%s worker_id=%s exceeded max_restarts=%s; not restarting",
                slot.index,
                slot.worker_id,
                self.max_restarts,
            )
            return

        if self.restart_delay > 0:
            # Interruptible delay so shutdown can cut short restarts.
            end = time.monotonic() + self.restart_delay
            while not self._shutdown and time.monotonic() < end:
                time.sleep(min(0.05, max(0.0, end - time.monotonic())))
            if self._shutdown:
                return

        slot.restarts += 1
        self._spawn_slot(slot)

    def monitor_once(self) -> None:
        """Check all slots once; restart any that have exited (if not shutting down)."""
        for slot in self._slots:
            proc = slot.process
            if proc is None:
                if not self._shutdown and not slot.abandoned:
                    # Slot empty — fill only if restart budget remains.
                    # Use strict < so exhausting max_restarts cannot respawn forever.
                    if self.max_restarts is None or slot.restarts < self.max_restarts:
                        self._spawn_slot(slot)
                continue
            if not proc.is_alive():
                self._handle_dead_slot(slot)

    def _signal_children(self, sig: signal.Signals) -> None:
        for slot in self._slots:
            proc = slot.process
            if proc is None or not proc.is_alive() or proc.pid is None:
                continue
            try:
                os.kill(proc.pid, sig)
                logger.info(
                    "sent %s to slot=%s pid=%s",
                    sig.name,
                    slot.index,
                    proc.pid,
                )
            except ProcessLookupError:
                pass
            except PermissionError:
                logger.exception(
                    "permission error signaling slot=%s pid=%s",
                    slot.index,
                    proc.pid,
                )

    def stop(self) -> None:
        """
        Gracefully stop all workers, then force-kill stragglers.

        Safe to call multiple times. Guarantees children are joined so the
        supervisor does not leave orphan worker processes.
        """
        self._shutdown = True
        logger.info(
            "stopping %s worker(s); graceful timeout=%.1fs",
            self.alive_count(),
            self.shutdown_timeout,
        )

        # 1) Ask workers to stop (finish in-flight or release claim).
        self._signal_children(signal.SIGTERM)

        # 2) Wait up to shutdown_timeout for clean exit.
        deadline = time.monotonic() + self.shutdown_timeout
        while time.monotonic() < deadline:
            alive = [s for s in self._slots if s.process is not None and s.process.is_alive()]
            if not alive:
                break
            remaining = deadline - time.monotonic()
            for slot in alive:
                if slot.process is not None:
                    slot.process.join(timeout=min(0.2, max(0.0, remaining)))

        # 3) Force-kill anyone still alive.
        stragglers = [
            s for s in self._slots if s.process is not None and s.process.is_alive()
        ]
        if stragglers:
            logger.warning(
                "force-killing %s worker(s) after graceful timeout",
                len(stragglers),
            )
            self._signal_children(signal.SIGKILL)
            for slot in stragglers:
                if slot.process is not None:
                    slot.process.join(timeout=5.0)
                # Jobs left running after hard kill — requeue immediately.
                self._requeue_dead_worker_jobs(slot.worker_id)

        # 4) Final join + clear slots.
        for slot in self._slots:
            if slot.process is not None:
                if slot.process.is_alive():
                    logger.error(
                        "orphan risk: slot=%s pid=%s still alive after SIGKILL",
                        slot.index,
                        slot.pid,
                    )
                else:
                    slot.process.join(timeout=0.1)
                slot.process = None
                slot.pid = None

        logger.info("supervisor stopped; all workers reaped")

    def run(self, *, install_signals: bool = True) -> None:
        """
        Start the pool and monitor until shutdown is requested.

        When *install_signals* is True (default), registers SIGINT/SIGTERM
        handlers (main thread only). Always runs :meth:`stop` in a finally
        block so a clean exit cannot leave children behind.
        """
        if install_signals:
            self.install_signal_handlers()
        try:
            self.start()
            logger.info(
                "supervisor running workers=%s db=%s prefix=%s",
                self.num_workers,
                self.db_path,
                self.worker_id_prefix,
            )
            while not self._shutdown:
                self.monitor_once()
                # If every slot is dead and we cannot restart, exit.
                if self.alive_count() == 0 and not self._shutdown:
                    restartable = any(
                        (not s.abandoned)
                        and (self.max_restarts is None or s.restarts < self.max_restarts)
                        for s in self._slots
                    )
                    if not restartable:
                        logger.error("all workers dead and max_restarts exhausted; exiting")
                        break
                self._interruptible_sleep(self.monitor_interval)
        finally:
            self.stop()

    def _interruptible_sleep(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        while not self._shutdown and time.monotonic() < end:
            time.sleep(min(0.1, max(0.0, end - time.monotonic())))

    def __enter__(self) -> "Supervisor":
        return self

    def __exit__(self, *exc: object) -> None:
        if self._started:
            self.stop()
