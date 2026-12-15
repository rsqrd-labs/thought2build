import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from arq.worker import create_worker

import combined_worker
import worker
from services.queue import BULK_QUEUE_NAME, FAST_QUEUE_NAME


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["cancel", "failure", "unexpected_return"])
async def test_combined_worker_preserves_lanes_and_stops_together(monkeypatch, stop):
    lanes = {}
    ready = asyncio.Event()
    release = asyncio.Event()

    def make_lane(settings, **kwargs):
        lane = create_worker(settings, **kwargs)
        lanes[lane.queue_name] = lane

        async def consume():
            if len(lanes) == 2:
                ready.set()
            await release.wait()
            if lane.queue_name == FAST_QUEUE_NAME:
                if stop == "failure":
                    raise ConnectionError("fast stopped")
                return
            await asyncio.Future()

        lane.async_run = consume
        lane.close = AsyncMock()
        return lane

    recovery = AsyncMock()
    monkeypatch.setattr(combined_worker, "run_recovery_loop", recovery)
    init = Mock()
    pool = AsyncMock()
    client = AsyncMock()
    engine = AsyncMock()
    monkeypatch.setattr(worker, "_initialize_process", init)
    monkeypatch.setattr(worker, "close_arq_pool", pool)
    monkeypatch.setattr(combined_worker, "get_shared_redis", lambda: client)
    monkeypatch.setattr(combined_worker, "async_engine", engine)
    monkeypatch.setattr(combined_worker, "create_worker", make_lane)
    task = asyncio.create_task(combined_worker.run())
    await asyncio.wait_for(ready.wait(), timeout=2)
    bulk, fast = lanes[BULK_QUEUE_NAME], lanes[FAST_QUEUE_NAME]
    assert bulk.health_check_key != fast.health_check_key
    assert bulk.max_jobs == worker.WorkerSettings.max_jobs
    assert fast.max_jobs == worker.FastWorkerSettings.max_jobs
    assert "stage_generate" in bulk.functions and "stage_generate" not in fast.functions
    assert "billing_process_webhook" in fast.functions
    assert "billing_process_webhook" not in bulk.functions
    assert bulk.on_startup is fast.on_startup is worker._start_lane
    assert bulk.on_shutdown is fast.on_shutdown is None
    if stop == "cancel":
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        release.set()
        with pytest.raises(ExceptionGroup) as error:
            await asyncio.wait_for(task, timeout=2)
        assert isinstance(
            error.value.exceptions[0],
            ConnectionError if stop == "failure" else RuntimeError,
        )
    recovery.assert_awaited_once_with(worker=True)
    init.assert_called_once()
    for lane in lanes.values():
        lane.close.assert_awaited_once()
    pool.assert_awaited_once()
    client.aclose.assert_awaited_once()
    engine.dispose.assert_awaited_once()
