"""Human-readable JSON logs with explicit, safe fields."""

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
import json
import re
import traceback
from pathlib import Path
from urllib.error import HTTPError


_context = ContextVar("audit_context", default={})


@contextmanager
def context(**fields):
    token = _context.set({**_context.get(), **fields})
    try:
        yield
    finally:
        _context.reset(token)


def explain(exc):
    name = type(exc).__name__
    if type(exc).__module__ == "auto_accept.rate" and name == "WriteBudgetReached":
        return str(exc)
    descriptions = {
        "AccountPaused": "The shared Telegram account guard is paused.",
        "PolicyChanged": "The policy changed or the cached decision expired before dispatch.",
        "ChatAdminRequiredError": "Telegram requires administrator permissions for this chat operation.",
        "UserNotParticipantError": "Telegram confirmed that the user is absent from the group.",
        "RpcCallFailError": "Telegram could not complete the request on its servers.",
        "TimeoutError": "The remote service did not respond before the timeout.",
        "URLError": "The worker could not reach the Kubernetes API over its verified connection.",
        "FloodWaitError": "Telegram instructed the account to wait before calling again.",
        "PeerFloodError": "Telegram reported an anti-spam restriction on this account.",
        "LeaseLost": "The worker could not confirm that it still owns its Kubernetes lease.",
        "ValueError": "A configured value or Telegram entity could not be resolved.",
    }
    return descriptions.get(name, f"The operation raised {name}.")


def failure(exc):
    """Capture the exception chain and call sites without locals, headers or payloads."""
    chain = []
    seen = set()
    current = exc
    while isinstance(current, BaseException) and id(current) not in seen:
        seen.add(id(current))
        name = type(current).__name__
        entry = {"type": name, "description": explain(current),
                 "frames": [{"file": Path(f.filename).name, "line": f.lineno, "function": f.name}
                            for f in traceback.extract_tb(current.__traceback__)]}
        if type(current).__module__.startswith("auto_accept.") and name in {"SourceError", "ConfigError"}:
            entry["description"] = str(current)
        for attr in ("code", "errno", "seconds"):
            value = getattr(current, attr, None)
            if isinstance(value, int):
                entry[attr] = value
        if isinstance(current, HTTPError):
            entry["http_status"] = current.code
        rpc_name = getattr(current, "message", None)
        if isinstance(rpc_name, str) and re.fullmatch(r"[A-Z][A-Z_0-9]{1,95}", rpc_name):
            entry["telegram_error"] = rpc_name
        chain.append(entry)
        cause = current.__cause__ or getattr(current, "reason", None)
        current = cause if isinstance(cause, BaseException) else current.__context__
    result = {"error": type(exc).__name__, "exception_chain": chain}
    if type(exc).__module__ == "auto_accept.rate" and type(exc).__name__ == "WriteBudgetReached":
        result.update(exc.details)
    return result


def emit(event, message, *, level="info", **fields):
    record = {"time": datetime.now(timezone.utc).isoformat(), "level": level,
              "event": event, "message": message, **_context.get(), **fields}
    print(json.dumps(record, separators=(",", ":"), ensure_ascii=False), flush=True)
