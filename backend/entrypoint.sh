#!/bin/sh
set -e

# Keep one idle database connection. Transient bursts can borrow more.
if [ "${1:-}" = "--compact" ]; then
    export DB_POOL_SIZE="${DB_POOL_SIZE:-1}"
    export DB_MAX_OVERFLOW="${DB_MAX_OVERFLOW:-9}"
    export DELEGATE_GENERATION_RECOVERY=false
    exec .venv/bin/python -m railway_compact
fi

# A sleeping API prepares once per deployment. The standard API still
# migrates and idempotently seeds starter templates before serving.
if [ "${1:-}" = "--serve-only" ]; then
    export DELEGATE_GENERATION_RECOVERY=true
else
    uv run --no-sync alembic upgrade head
    uv run --no-sync python -m scripts.seed_templates
    if [ "${1:-}" = "--prepare-only" ]; then
        exit 0
    fi
fi

# Gunicorn owns the bind address and WEB_CONCURRENCY.
exec .venv/bin/gunicorn main:app -c gunicorn.conf.py
