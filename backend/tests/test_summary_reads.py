"""Exercise the read projections against SQL without a running Postgres server."""

import json
from uuid import uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import event
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import database
from middleware.auth import get_current_user
from models import User
from routers import stage, workspace
from services.pipeline.stage_manager import stage_manager

OWNER, WORKSPACE, STAGE, RUN = (uuid4() for _ in range(4))
NOW = "2026-09-01T00:00:00+00:00"


@pytest.fixture
async def sessions(monkeypatch):
    # Deliberately omit the document, snapshot and prepared-prompt columns.
    # A regression to reading a full ORM row fails even with tiny fixtures.
    engine = create_async_engine("sqlite+aiosqlite://")
    async with engine.begin() as conn:
        sql = conn.exec_driver_sql
        await sql(
            "CREATE TABLE workspaces (id TEXT, user_id TEXT, name TEXT, "
            "status TEXT, mode TEXT, created_at TEXT, updated_at TEXT)"
        )
        await sql(
            "INSERT INTO workspaces VALUES (?, ?, 'Demo', ?, 'standard', ?, ?)",
            [
                (WORKSPACE.hex, OWNER.hex, "active", NOW, NOW),
                (uuid4().hex, OWNER.hex, "archived", NOW, NOW),
                (uuid4().hex, uuid4().hex, "active", NOW, NOW),
            ],
        )
        await sql("CREATE TABLE stages (id TEXT, workspace_id TEXT, type, status)")
        await sql(
            "INSERT INTO stages VALUES (?, ?, 'harness', 'draft')",
            (STAGE.hex, WORKSPACE.hex),
        )
        await sql(
            "CREATE TABLE stage_versions (id TEXT, stage_id TEXT, version INTEGER, "
            "created_by, created_at, research_context, research_sources)"
        )
        vid = uuid4().hex
        await sql(
            "INSERT INTO stage_versions VALUES (?, ?, ?, 'ai', ?, ?, ?)",
            [
                (uuid4().hex, STAGE.hex, 1, NOW, None, None),
                (uuid4().hex, STAGE.hex, 2, NOW, "", None),
                (vid, STAGE.hex, 3, NOW, "private text", '[{"url":"https://a.org"}]'),
            ],
        )
        await sql(
            "CREATE TABLE eval_results (stage_version_id TEXT, coverage_percent, "
            "created_at)"
        )
        await sql("INSERT INTO eval_results VALUES (?, 85, ?)", (vid, NOW))
        await sql(
            "CREATE TABLE stage_generation_runs (id TEXT, stage_id TEXT, action, "
            "status, phase, completed_parts, total_parts, started_at, deadline_at, "
            "heartbeat_at, cancel_requested_at, finished_at, result_version, "
            "error_code, partial_saved, refunded_credits, deduction_ledger_id TEXT)"
        )
        await sql(
            "INSERT INTO stage_generation_runs VALUES "
            "(?, ?, 'resume', 'running', 'drafting', 1, 2, ?, ?, ?, "
            "NULL, NULL, NULL, NULL, 0, 0, ?)",
            (RUN.hex, STAGE.hex, NOW, NOW, NOW, uuid4().hex),
        )
        await sql(
            "CREATE TABLE stage_generation_chunks (id TEXT, generation_run_id TEXT, "
            "ordinal INTEGER, content TEXT)"
        )
        await sql(
            "INSERT INTO stage_generation_chunks VALUES (?, ?, 0, 'first')",
            (uuid4().hex, RUN.hex),
        )
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(database, "AsyncSessionLocal", factory)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
async def client(sessions):
    app = FastAPI()
    app.include_router(workspace.router)
    app.include_router(stage.router)
    app.dependency_overrides[get_current_user] = lambda: User(id=OWNER)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


async def test_dashboard_returns_only_owned_active_metadata_and_coverage(client):
    response = await client.get("/workspaces/summaries")
    assert response.status_code == 200
    (item,) = response.json()
    assert item["id"] == str(WORKSPACE)
    assert item["coverage_summary"]["percent"] == 85
    assert item["stages"] == [{"id": str(STAGE), "type": "harness", "status": "draft"}]
    assert "problem_statement" not in item


async def test_version_summaries_preserve_sources_and_order_without_bodies(client):
    response = await client.get(f"/stages/{STAGE}/version-summaries")
    assert response.status_code == 200
    rows = response.json()
    assert [v["version"] for v in rows] == [3, 2, 1]
    assert [v["has_research"] for v in rows] == [True, False, False]
    assert rows[0]["research_sources"][0]["url"] == "https://a.org"
    assert all("content" not in v and "research_context" not in v for v in rows)


@pytest.mark.parametrize("path", ["version-summaries", "generation"])
async def test_metadata_reads_hide_other_owners_stages(client, sessions, path):
    async with sessions.begin() as conn:
        await conn.exec_driver_sql("UPDATE workspaces SET user_id = ?", (uuid4().hex,))
    assert (await client.get(f"/stages/{STAGE}/{path}")).status_code == 404


async def test_reconnect_preserves_resume_and_credit_status(client):
    response = await client.get(f"/stages/{STAGE}/generation")
    assert response.status_code == 200
    assert response.json()["action"] == "resume"
    assert response.json()["credit_was_deducted"] is True


async def test_observer_releases_connection_before_checkpoint_and_progress(sessions):
    checked_out = []
    event.listen(sessions.sync_engine, "checkout", lambda *_: checked_out.append(1))
    event.listen(sessions.sync_engine, "checkin", lambda *_: checked_out.pop())
    stream = stage_manager._observe_queued_generation(
        RUN, stage_id=STAGE, stage_type="harness"
    )
    try:
        assert json.loads(await anext(stream)) == {"stream_reset": True}
        assert not checked_out
        assert await anext(stream) == "first"
        assert json.loads(await anext(stream))["progress"]["completed_parts"] == 1
        assert not checked_out
    finally:
        await stream.aclose()


@pytest.mark.parametrize("status", ["succeeded", "blocked"])
async def test_observer_reads_only_the_terminal_payload(sessions, status):
    async with sessions.begin() as conn:
        sql = conn.exec_driver_sql
        await sql("UPDATE stage_generation_runs SET status = ?", (status,))
        # The other large column must remain unread even on the last poll.
        if status == "succeeded":
            await sql("ALTER TABLE stages ADD COLUMN content TEXT")
            await sql("UPDATE stages SET content = 'canonical document'")
        else:
            await sql("ALTER TABLE stages ADD COLUMN quality_gate_payload TEXT")
            await sql(
                "UPDATE stages SET quality_gate_payload = ?",
                (json.dumps({"kind": "incomplete_output"}),),
            )

    stream = stage_manager._observe_queued_generation(
        RUN, stage_id=STAGE, stage_type="harness"
    )
    events = [item async for item in stream]
    if status == "succeeded":
        assert json.loads(events[0]) == {"stream_reset": True}
        assert events[1] == "canonical document"
        assert json.loads(events[2]) == {"done": True, "stage_id": str(STAGE)}
    else:
        assert json.loads(events[0]) == {
            "quality_gate_failed": {"kind": "incomplete_output"}
        }
        terminal = json.loads(events[1])["generation_terminal"]
        assert terminal["status"] == "blocked"
        assert terminal["credit_was_deducted"] is True
