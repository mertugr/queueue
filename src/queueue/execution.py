"""Process-isolated handler execution with hard kill on timeout."""

from __future__ import annotations

import logging
import multiprocessing as mp
import os
import signal
import time
import traceback
from typing import Any, Optional, Sequence

logger = logging.getLogger(__name__)

_TERM_GRACE_SECONDS = 1.0
_JOIN_AFTER_KILL_SECONDS = 5.0


class JobTimeoutError(TimeoutError):
    """Raised when a handler process exceeds its timeout and is terminated."""

    def __init__(self, message: str, *, pid: Optional[int] = None):
        super().__init__(message)
        self.pid = pid


class HandlerProcessError(RuntimeError):
    """Handler child exited with an error payload."""

    def __init__(self, exc_type: str, message: str, tb: str = ""):
        self.exc_type = exc_type
        self.tb = tb
        super().__init__(f"{exc_type}: {message}")


def _handler_child_main(
    job_type: str,
    payload: dict[str, Any],
    handler_modules: list[str],
    result_queue: "mp.Queue[Any]",
) -> None:
    """Child: own process group, load handlers, run one job, put result on queue."""
    if hasattr(os, "setpgrp"):
        try:
            os.setpgrp()
        except OSError:
            pass

    try:
        import sys
        # Allow tests/app code on path (parent may set QUEUEUE_PYTHONPATH).
        extra = __import__("os").environ.get("QUEUEUE_PYTHONPATH", "")
        for part in extra.split(":"):
            part = part.strip()
            if part and part not in sys.path:
                sys.path.insert(0, part)

        import queueue.handlers  # noqa: F401
        from queueue.handlers import get_handler
        from queueue.worker import load_handler_modules

        if handler_modules:
            load_handler_modules(handler_modules)

        handler = get_handler(job_type)
        if handler is None:
            result_queue.put(
                (
                    "err",
                    "KeyError",
                    f"no handler registered for job_type={job_type!r}",
                    "",
                )
            )
            return

        value = handler(payload)
        try:
            result_queue.put(("ok", value))
        except Exception as ser_err:
            result_queue.put(
                (
                    "err",
                    type(ser_err).__name__,
                    f"handler result not serializable: {ser_err}",
                    traceback.format_exc(),
                )
            )
    except BaseException as e:
        try:
            result_queue.put(
                ("err", type(e).__name__, str(e), traceback.format_exc())
            )
        except Exception:
            pass


def pid_alive(pid: Optional[int]) -> bool:
    """Return True if *pid* refers to a live process."""
    if pid is None or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def terminate_process_tree(
    proc: mp.Process,
    *,
    grace_seconds: float = _TERM_GRACE_SECONDS,
) -> bool:
    """
    SIGTERM then SIGKILL a process (and its process group when possible).

    Returns True if the process is confirmed dead (or never started).
    """
    if proc is None:
        return True
    pid = proc.pid
    if pid is None or not proc.is_alive():
        proc.join(timeout=0.2)
        return (not proc.is_alive()) and (pid is None or not pid_alive(pid))

    def _signal(sig: signal.Signals) -> None:
        assert pid is not None
        if hasattr(os, "killpg"):
            try:
                os.killpg(pid, sig)
                return
            except ProcessLookupError:
                return
            except PermissionError:
                pass
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            return

    _signal(signal.SIGTERM)
    proc.join(timeout=grace_seconds)
    if proc.is_alive() or pid_alive(pid):
        logger.warning(
            "handler pid=%s still alive after SIGTERM; sending SIGKILL", pid
        )
        _signal(signal.SIGKILL)
        proc.join(timeout=_JOIN_AFTER_KILL_SECONDS)

    if proc.is_alive():
        try:
            proc.kill()
        except Exception:
            pass
        proc.join(timeout=2.0)

    dead = (not proc.is_alive()) and (not pid_alive(pid))
    if not dead:
        logger.error("handler pid=%s still alive after SIGKILL", pid)
    return dead


def run_handler_in_process(
    job_type: str,
    payload: dict[str, Any],
    *,
    timeout_seconds: float,
    handler_modules: Optional[Sequence[str]] = None,
    ctx: Optional[mp.context.BaseContext] = None,
    term_grace_seconds: float = _TERM_GRACE_SECONDS,
    proc_holder: Optional[list] = None,
) -> Any:
    """
    Run a registered handler in a child process.

    On timeout the child process group is SIGTERM'd then SIGKILL'd and reaped.
    Raises :class:`JobTimeoutError` if timed out (process is dead).
    Raises :class:`HandlerProcessError` or ``KeyError`` on handler failure.
    """
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be > 0")

    context = ctx or mp.get_context("spawn")
    result_queue: mp.Queue = context.Queue(maxsize=1)
    modules = list(handler_modules or [])

    proc = context.Process(
        target=_handler_child_main,
        name=f"queueue-handler-{job_type[:24]}",
        args=(job_type, dict(payload or {}), modules, result_queue),
        daemon=False,
    )
    if proc_holder is not None:
        proc_holder.clear()
        proc_holder.append(proc)

    proc.start()
    child_pid = proc.pid
    logger.debug("started handler child pid=%s type=%s", child_pid, job_type)

    proc.join(timeout=timeout_seconds)

    if proc.is_alive():
        logger.warning(
            "handler child pid=%s timed out after %.3fs — terminating",
            child_pid,
            timeout_seconds,
        )
        dead = terminate_process_tree(proc, grace_seconds=term_grace_seconds)
        try:
            while True:
                try:
                    result_queue.get_nowait()
                except Exception:
                    break
        except Exception:
            pass
        try:
            result_queue.close()
        except Exception:
            pass
        if proc_holder is not None:
            proc_holder.clear()

        if not dead and pid_alive(child_pid):
            raise RuntimeError(
                f"failed to kill timed-out handler process pid={child_pid}"
            )
        raise JobTimeoutError(
            f"job handler timed out after {timeout_seconds}s "
            f"(handler pid={child_pid} terminated)",
            pid=child_pid,
        )

    proc.join(timeout=1.0)
    if proc_holder is not None:
        proc_holder.clear()

    msg = None
    try:
        msg = result_queue.get(timeout=1.0)
    except Exception:
        msg = None
    try:
        result_queue.close()
    except Exception:
        pass

    if msg is None:
        raise HandlerProcessError(
            "RuntimeError",
            f"handler process exited without result (exitcode={proc.exitcode})",
            "",
        )

    kind = msg[0]
    if kind == "ok":
        return msg[1]
    if kind == "err":
        _, exc_type, message, tb = msg
        if exc_type == "KeyError":
            raise KeyError(message)
        raise HandlerProcessError(exc_type, message, tb)
    raise HandlerProcessError("RuntimeError", f"unknown child message: {msg!r}", "")


def assert_process_dead(pid: Optional[int], *, label: str = "process") -> None:
    """Raise AssertionError if *pid* is still alive (test helper)."""
    if pid is None:
        return
    for _ in range(40):
        if not pid_alive(pid):
            return
        time.sleep(0.05)
    raise AssertionError(f"orphan {label} still alive: pid={pid}")
