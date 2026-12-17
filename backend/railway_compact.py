"""Single-process Railway deployment for pre-launch traffic only.

Run one Uvicorn instance with both ARQ consumers. FastAPI owns the Redis
client, logging, tracing and the one recovery loop for this process.
"""

import asyncio
import os
from contextlib import asynccontextmanager

import uvicorn

import combined_worker
import worker
from database import async_engine
from services.queue import BULK_QUEUE_NAME, FAST_QUEUE_NAME, close_arq_pool


@asynccontextmanager
async def _queues(server: uvicorn.Server):
    waiting = {BULK_QUEUE_NAME, FAST_QUEUE_NAME}
    ready = asyncio.Event()

    async def started(ctx):
        await worker._start_lane(ctx)
        waiting.remove(ctx["redis"].default_queue_name)
        if not waiting:
            ready.set()

    async def consume():
        async with asyncio.TaskGroup() as group:
            # Halve idle queue polling. Keep separate concurrency limits and
            # all cron schedules, including billing and worker readiness.
            combined_worker.start_lanes(group, on_startup=started, poll_delay=1.0)

    def stopped(task):
        # Do not continue serving if either queue dies. Wake startup as well
        # so the deploy fails immediately instead of timing out.
        server.should_exit = True
        ready.set()

    consumers = asyncio.create_task(consume())
    consumers.add_done_callback(stopped)
    try:
        async with asyncio.timeout(25):
            await ready.wait()
        if consumers.done():
            await consumers
            raise RuntimeError("Queues stopped before API startup")
        yield
    finally:
        consumers.remove_done_callback(stopped)
        consumers.cancel()
        try:
            await consumers
        except asyncio.CancelledError:
            pass
        finally:
            await close_arq_pool()


async def serve(app):
    config = uvicorn.Config(
        app,
        host="0.0.0.0",  # nosec B104 - Railway HTTP ingress
        port=int(os.environ.get("PORT", "8000")),
        workers=1,
        lifespan="on",
        log_config=None,
        access_log=False,  # Use the API's redacted request logs.
        timeout_graceful_shutdown=int(os.environ.get("WEB_GRACEFUL_TIMEOUT", "30")),
    )
    server = uvicorn.Server(config)
    original = app.router.lifespan_context
    failure = None

    @asynccontextmanager
    async def lifespan(application):
        nonlocal failure
        async with original(application) as state:
            try:
                async with _queues(server):
                    yield state
            except Exception as exc:
                # Let the API drain its shared clients before failing the
                # process. Uvicorn logs lifespan failures without re-raising.
                failure = exc
        if failure is not None:
            raise failure

    app.router.lifespan_context = lifespan
    try:
        await server.serve()
        if failure is not None:
            raise failure
        if not server.started:
            raise RuntimeError("API startup failed")
    finally:
        app.router.lifespan_context = original
        await async_engine.dispose()


if __name__ == "__main__":
    from main import app

    asyncio.run(serve(app))
