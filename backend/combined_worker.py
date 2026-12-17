"""Opt-in low-traffic deployment. Run both ARQ queues in one Python process.

Each consumer keeps its own Redis queue, health key, concurrency limit, job
timeouts and crons. They share an event loop, so use the separate processes
when CPU pressure or fault isolation matters.
"""

import asyncio
import signal
from collections.abc import Awaitable, Callable
from typing import Any

from arq.worker import Worker, create_worker

import worker
from database import async_engine, get_shared_redis
from services.pipeline.recovery_service import run_recovery_loop


async def _serve_lane(lane: Worker) -> None:
    try:
        await lane.async_run()
        # Neither lane is a burst worker. Never leave a half-healthy process
        # running when the other queue has lost its consumer.
        raise RuntimeError(f"Consumer exited unexpectedly: {lane.queue_name}")
    finally:
        # handle_signals=False makes ARQ cancel and retry active jobs on close.
        await lane.close()


def start_lanes(
    group: asyncio.TaskGroup,
    *,
    on_startup: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    poll_delay: float = 0.5,
) -> None:
    """Start both queue consumers under a single owner of shared resources."""
    for settings in (worker.WorkerSettings, worker.FastWorkerSettings):
        lane = create_worker(
            settings,
            handle_signals=False,
            on_startup=on_startup or worker._start_lane,
            on_shutdown=None,
            poll_delay=poll_delay,
        )
        group.create_task(_serve_lane(lane), name=lane.queue_name)


async def run() -> None:
    worker._initialize_process()
    try:
        async with asyncio.TaskGroup() as group:
            # Independent of ARQ job slots, even when both queues are full.
            group.create_task(run_recovery_loop(worker=True), name="stage-recovery")
            start_lanes(group)
    finally:
        # Both consumers have stopped using the shared clients.
        await worker.close_arq_pool()
        await get_shared_redis().aclose()
        await async_engine.dispose()


async def main() -> None:
    loop = asyncio.get_running_loop()
    task = asyncio.create_task(run())
    # Individual ARQ signal handlers would overwrite each other.
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        pass
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


if __name__ == "__main__":
    asyncio.run(main())
