"""Built-in job handlers and registry helpers."""

from __future__ import annotations

import time
from typing import Any, Callable, Dict

# Handler signature: payload dict -> result (JSON-serializable preferred)
Handler = Callable[[dict[str, Any]], Any]

_REGISTRY: Dict[str, Handler] = {}


def register(job_type: str, handler: Handler | None = None):
    """Register a handler. Can be used as a decorator or function call."""

    def decorator(fn: Handler) -> Handler:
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
    """Sleep for ``seconds`` then return 'slept'."""
    seconds = float(payload.get("seconds", 1.0))
    time.sleep(seconds)
    return f"slept {seconds}s"


@register("fail")
def handle_fail(payload: dict[str, Any]) -> Any:
    """Always raise an error (for testing retries)."""
    msg = payload.get("message", "intentional failure")
    raise RuntimeError(msg)


def _register_builtins() -> None:
    # Re-bind after clear: decorator already registered at import time,
    # so only needed if clear wiped them.
    if "echo" not in _REGISTRY:
        register("echo", handle_echo)
    if "sleep" not in _REGISTRY:
        register("sleep", handle_sleep)
    if "fail" not in _REGISTRY:
        register("fail", handle_fail)


_register_builtins()
