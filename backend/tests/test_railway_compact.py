import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI

import railway_compact as compact
from services.queue import BULK_QUEUE_NAME, FAST_QUEUE_NAME


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["shutdown", "startup_failure", "failure"])
async def test_compact_api_and_queues_share_lifetime(monkeypatch, stop):
    events = []
    fail = asyncio.Event()
    queues = {BULK_QUEUE_NAME, FAST_QUEUE_NAME}

    @asynccontextmanager
    async def lifespan(app):
        events.append("api-start")
        yield
        events.append("api-stop")

    app = FastAPI(lifespan=lifespan)
    dispose = AsyncMock()
    monkeypatch.setattr(compact, "async_engine", SimpleNamespace(dispose=dispose))
    monkeypatch.setattr(compact, "close_arq_pool", AsyncMock())
    start = AsyncMock()
    monkeypatch.setattr(compact.worker, "_start_lane", start)

    def start_lanes(group, *, on_startup, poll_delay):
        assert poll_delay == 1.0

        async def run(name):
            try:
                if stop == "startup_failure" and name == FAST_QUEUE_NAME:
                    raise ConnectionError("redis unavailable")
                await on_startup({"redis": SimpleNamespace(default_queue_name=name)})
                events.append(name)
                if name == BULK_QUEUE_NAME:
                    await fail.wait()
                    raise ConnectionError("lost Redis")
                await asyncio.Future()
            finally:
                events.append("closed " + name)

        for name in (BULK_QUEUE_NAME, FAST_QUEUE_NAME):
            group.create_task(run(name))

    monkeypatch.setattr(compact.combined_worker, "start_lanes", start_lanes)
    server = compact.uvicorn.Server
    actual = []

    def capture(config):
        actual.append(server(config))
        return actual[-1]

    monkeypatch.setenv("PORT", "0")
    monkeypatch.setattr(compact.uvicorn, "Server", capture)
    original = app.router.lifespan_context
    async with asyncio.timeout(5):
        task = asyncio.create_task(compact.serve(app))
        while not task.done() and (not actual or not actual[0].started):
            await asyncio.sleep(0.01)
        if stop == "startup_failure":
            assert not actual[0].started
        else:
            assert actual[0].started
            assert events[0] == "api-start" and set(events[1:]) == queues
            assert start.await_count == 2
        if stop == "shutdown":
            actual[0].should_exit = True
            await task
        else:
            fail.set()
            with pytest.raises(ExceptionGroup) as caught:
                await task
            assert isinstance(caught.value.exceptions[0], ConnectionError)

    assert events[-1] == "api-stop"
    assert all("closed " + q in events for q in queues)
    assert app.router.lifespan_context is original
    compact.close_arq_pool.assert_awaited_once()
    dispose.assert_awaited_once()
