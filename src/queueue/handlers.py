"""Built-in job handlers and registry helpers."""

from __future__ import annotations

import time
from typing import Any, Callable, Dict

# Handler signature: payload dict -> result (JSON-serializable preferred)
Handler = Callable[[dict[str, Any]], Any]

_REGISTRY: Dict[str, Handler] = {}

# Cap for built-in sleep handler (DoS mitigation).
MAX_SLEEP_SECONDS = 60.0


def register(job_type: str, handler: Handler | None = None, *, replace: bool = False):
    """
    Register a handler. Can be used as a decorator or function call.

    By default refuses to overwrite an existing registration (set
    ``replace=True`` to allow).
    """

    def decorator(fn: Handler) -> Handler:
        if job_type in _REGISTRY and not replace and _REGISTRY[job_type] is not fn:
            raise ValueError(
                f"handler already registered for job_type={job_type!r}; "
                f"pass replace=True to overwrite"
            )
        _REGISTRY[job_type] = fn
        return fn

    if handler is not None:
        return decorator(handler)
    return decorator


def get_handler(job_type: str) -> Handler | None:
    return _REGISTRY.get(job_type)


def list_handlers() -> list[str]:
    return sorted(_REGISTRY.keys())


def clear_handlers() -> None:
    """Clear registry (intended for tests)."""
    _REGISTRY.clear()
    _register_builtins()


# --- Built-in handlers (useful for demos and tests) ---


@register("echo")
def handle_echo(payload: dict[str, Any]) -> Any:
    """Return the payload as the result."""
    return payload.get("message", payload)


@register("sleep")
def handle_sleep(payload: dict[str, Any]) -> str:
    """Sleep for ``seconds`` (capped) then return 'slept'."""
    seconds = float(payload.get("seconds", 1.0))
    if seconds < 0:
        raise ValueError("seconds must be >= 0")
    seconds = min(seconds, MAX_SLEEP_SECONDS)
    time.sleep(seconds)
    return f"slept {seconds}s"


@register("fail")
def handle_fail(payload: dict[str, Any]) -> Any:
    """Always raise an error (for testing retries)."""
    msg = payload.get("message", "intentional failure")
    raise RuntimeError(msg)


def _register_builtins() -> None:
    # Re-bind after clear with replace so re-registration is allowed.
    register("echo", handle_echo, replace=True)
    register("sleep", handle_sleep, replace=True)
    register("fail", handle_fail, replace=True)


_register_builtins()
