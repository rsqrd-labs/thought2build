"""Gunicorn production config (F4 — scalability audit, docs/SCALABILITY_AUDIT.md).

The single source of truth for how the API process is launched, referenced by
``entrypoint.sh`` (the Docker image), ``Procfile`` (Railway/Heroku-style), and
``railway.json`` so the worker count is configured in exactly one place.

Railway starts one API worker by default to limit idle memory. Other hosts
retain two. Set WEB_CONCURRENCY explicitly for redundancy or more capacity.
Check the Postgres pool budget (RUNBOOK §15) before adding workers.

**Deliberately no ``max_requests`` / worker recycling.** A recycled worker
severs every in-flight multi-minute SSE generation stream the moment it
restarts, so a routine recycle would kill live generations. The graceful
shutdown window (``WEB_GRACEFUL_TIMEOUT``) is the only restart lever, and it lets
in-flight short requests finish on a real (deploy) restart. Long SSE streams are
bounded by the stream watchdog (``LLM_STREAM_*``), never by gunicorn.
"""

from __future__ import annotations

import os


def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    """Parse a positive int env var, falling back to ``default`` on any junk."""
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        return default


# Async ASGI app → uvicorn worker class.
worker_class = "uvicorn.workers.UvicornWorker"

# An explicit operator setting always wins over the platform default.
workers = _env_int("WEB_CONCURRENCY", 1 if os.getenv("RAILWAY_SERVICE_ID") else 2)

# Bound how long a graceful restart waits for in-flight requests before
# force-closing, so a deploy never hangs indefinitely. Defaults to gunicorn's
# own 30s (no behaviour change) and is env-overridable.
graceful_timeout = _env_int("WEB_GRACEFUL_TIMEOUT", 30)

# Honour Railway's injected $PORT; default to 8000 for the Docker image / local.
bind = f"0.0.0.0:{os.getenv('PORT', '8000')}"
