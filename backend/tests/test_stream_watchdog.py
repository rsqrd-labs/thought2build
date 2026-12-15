"""Stream watchdog, runtime tier fallback, and output-budget tests.

These cover the issue-#19 fixes: a steadily streaming generation is never
killed regardless of total duration (the old flat per-stream timeout was the
failure mode), a stalled stream dies at the idle bound, runaway streams die at
the hard cap, failed strong-tier generations retry once on the mid tier, and
output budgets are clamped to the model's output-token ceiling.
"""

from __future__ import annotations

import asyncio
from unittest.mock import MagicMock, patch

import pytest

from services.llm.base import ProviderError, ProviderTimeoutError
from services.llm.output_budget import (
    OUTPUT_TOKEN_BUDGETS,
    resolve_output_budget,
)
from services.pipeline import stage_manager as stage_manager_module
from services.pipeline.stage_manager import (
    StreamWatchdogTimeout,
    _chunk_output_budget,
    _chunk_specs_for_stage,
    _runtime_fallback_route,
    _same_provider_fallback_allowed,
    _watchdog_stream,
)


def _patch_watchdog(idle: float, cap: float):
    return (
        patch.object(
            stage_manager_module.settings,
            "stage_provider_idle_timeout_seconds",
            idle,
        ),
        patch.object(
            stage_manager_module.settings,
            "stage_provider_call_timeout_seconds",
            cap,
        ),
    )


@pytest.mark.asyncio
async def test_watchdog_kills_stalled_stream_at_idle_bound() -> None:
    async def stalled():
        await asyncio.sleep(5)
        yield "too late"

    idle_patch, cap_patch = _patch_watchdog(0.05, 10.0)
    with idle_patch, cap_patch:
        with pytest.raises(StreamWatchdogTimeout) as exc_info:
            async for _ in _watchdog_stream(
                stalled(), stage_type="spec", provider="anthropic"
            ):
                pass

    assert exc_info.value.kind == "idle"
    assert isinstance(exc_info.value, TimeoutError)


@pytest.mark.asyncio
async def test_watchdog_allows_slow_but_steady_stream() -> None:
    """A generation that keeps producing tokens must never be killed, even
    when its total duration far exceeds the idle bound — this is the exact
    long-input regression behind issue #19."""

    async def steady():
        for index in range(20):
            await asyncio.sleep(0.02)
            yield f"token-{index} "

    idle_patch, cap_patch = _patch_watchdog(0.1, 10.0)
    with idle_patch, cap_patch:
        tokens = [
            token
            async for token in _watchdog_stream(
                steady(), stage_type="spec", provider="anthropic"
            )
        ]

    assert len(tokens) == 20


@pytest.mark.asyncio
async def test_watchdog_treats_empty_sentinels_as_liveness() -> None:
    """Adapters yield empty-string sentinels for provider events with no
    visible text (reasoning/thinking deltas, pings).  These must reset the
    idle timer — a reasoning model silent for longer than the idle bound
    stays alive while provider events keep arriving — but must never be
    forwarded to the consumer."""

    async def thinking_then_text():
        # 8 sentinel gaps of 0.03s: each below the 0.1s idle bound, but the
        # total silent-thinking phase (0.24s) is far beyond it.
        for _ in range(8):
            await asyncio.sleep(0.03)
            yield ""
        yield "artifact"

    idle_patch, cap_patch = _patch_watchdog(0.1, 10.0)
    with idle_patch, cap_patch:
        tokens = [
            token
            async for token in _watchdog_stream(
                thinking_then_text(), stage_type="spec", provider="anthropic"
            )
        ]

    assert tokens == ["artifact"]


@pytest.mark.asyncio
async def test_watchdog_enforces_hard_cap_on_runaway_stream() -> None:
    async def runaway():
        while True:
            await asyncio.sleep(0.01)
            yield "x"

    idle_patch, cap_patch = _patch_watchdog(10.0, 0.08)
    with idle_patch, cap_patch:
        with pytest.raises(StreamWatchdogTimeout) as exc_info:
            async for _ in _watchdog_stream(
                runaway(), stage_type="tasks", provider="openai"
            ):
                pass

    assert exc_info.value.kind == "hard_cap"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("idle", "cap", "expected_kind"),
    [
        (0.01, 10.0, "idle"),
        (10.0, 0.01, "hard_cap"),
    ],
)
async def test_watchdog_timeouts_open_provider_circuit(
    idle: float,
    cap: float,
    expected_kind: str,
) -> None:
    """Synthesized watchdog failures must participate in provider health.

    Cancelling the adapter iterator cannot record the watchdog's subsequently
    created timeout, so the watchdog owns the exactly-once circuit update.
    """
    from services.llm import provider_status

    async def stalled():
        await asyncio.sleep(5)
        yield "too late"

    provider_status._FAILURES.clear()
    try:
        idle_patch, cap_patch = _patch_watchdog(idle, cap)
        with idle_patch, cap_patch:
            for _ in range(provider_status._UNHEALTHY_FAILURE_THRESHOLD):
                with pytest.raises(StreamWatchdogTimeout) as exc_info:
                    async for _ in _watchdog_stream(
                        stalled(), stage_type="spec", provider="openai"
                    ):
                        pass
                assert exc_info.value.kind == expected_kind

        assert provider_status.can_route("openai") is False
        assert provider_status._FAILURES["openai"].count == 3
    finally:
        provider_status._FAILURES.clear()
        provider_status.record_provider_success("openai")


def test_runtime_fallback_route_escalates_on_same_provider(
    monkeypatch,
) -> None:
    # Pin the cheap-primary policy on explicitly (independent of the product
    # default): on it, core gen starts on the cheap primary (Haiku, small) and a
    # runtime failure escalates to the provider's mid tier (Sonnet).
    from services.llm import tier_policy

    monkeypatch.setattr(tier_policy.settings, "core_cheap_primary", True)

    same_provider = MagicMock()
    same_provider.provider = "anthropic"
    same_provider.model = "claude-sonnet-4-6"
    same_provider.model_tier = "mid"
    monkeypatch.setattr(
        stage_manager_module, "resolve_llm_route", lambda **_kwargs: same_provider
    )

    primary = MagicMock()
    primary.provider = "anthropic"
    primary.model = "claude-haiku-4-5-20251001"
    primary.model_tier = "small"
    primary.operation = "spec.generate"

    fallback = _runtime_fallback_route(primary)

    assert fallback is same_provider
    assert fallback.provider == primary.provider
    assert fallback.model_tier == "mid"


def test_runtime_fallback_route_moves_provider_at_last_same_provider_tier(
    monkeypatch,
) -> None:
    # Once the same-provider ladder is exhausted, recovery must continue on a
    # healthy configured provider instead of failing the paid run.
    from services.llm import tier_policy

    monkeypatch.setattr(tier_policy.settings, "core_cheap_primary", True)

    mid = MagicMock()
    mid.provider = "anthropic"
    mid.model = "claude-sonnet-4-6"
    mid.model_tier = "mid"
    mid.operation = "spec.generate"

    fallback = _runtime_fallback_route(mid)
    assert fallback is not None
    assert fallback.provider != mid.provider
    assert fallback.cross_provider_fallback is True


def test_runtime_fallback_route_can_skip_throttled_provider(monkeypatch) -> None:
    """A spent 429 retry budget must change providers, not model size."""
    primary = MagicMock()
    primary.provider = "anthropic"
    primary.model = "claude-haiku-4-5-20251001"
    primary.model_tier = "small"
    primary.operation = "spec.generate"

    def unexpected_same_provider_route(**_kwargs):
        raise AssertionError("same-provider escalation must be skipped after 429s")

    monkeypatch.setattr(
        stage_manager_module,
        "resolve_llm_route",
        unexpected_same_provider_route,
    )

    fallback = _runtime_fallback_route(primary, allow_same_provider=False)

    assert fallback is not None
    assert fallback.provider != primary.provider
    assert fallback.cross_provider_fallback is True


def test_same_provider_fallback_is_skipped_for_shared_failure_domains() -> None:
    assert (
        _same_provider_fallback_allowed(ProviderTimeoutError("openrouter", 240))
        is False
    )
    assert _same_provider_fallback_allowed(TimeoutError("watchdog")) is False
    assert (
        _same_provider_fallback_allowed(
            ProviderError("openrouter", RuntimeError("bad key"), status_code=401)
        )
        is False
    )
    assert (
        _same_provider_fallback_allowed(
            ProviderError("openrouter", RuntimeError("no balance"), status_code=402)
        )
        is False
    )
    assert (
        _same_provider_fallback_allowed(
            ProviderError("openrouter", RuntimeError("one model down"), status_code=502)
        )
        is True
    )


def test_output_budgets_carry_reasoning_headroom() -> None:
    """Core generation budgets must exceed the pre-fix 8K ceiling: reasoning
    tokens share the budget with visible output on frontier models."""
    for operation in (
        "spec.generate",
        "plan.generate",
        "harness.generate",
        "tasks.generate",
    ):
        assert OUTPUT_TOKEN_BUDGETS[operation] > 8192


def test_resolve_output_budget_clamps_to_model_ceiling() -> None:
    # Gemini Flash-Lite's catalog ceiling (8192) is below the spec budget — the
    # budget is clamped down to the model's hard ceiling. (The core-gen ceilings
    # across all three providers were raised to 64K — below every current-gen
    # model's real output cap — so the cheap primaries are never clamped and the
    # limit-stop repair has real headroom.)
    assert (
        resolve_output_budget(
            "spec.generate",
            provider="google",
            model="gemini-3.5-flash-lite",
        )
        == 8192
    )
    # Opus's ceiling (64000) is above the spec budget — budget wins.
    assert (
        resolve_output_budget(
            "spec.generate",
            provider="anthropic",
            model="claude-opus-4-8",
        )
        == OUTPUT_TOKEN_BUDGETS["spec.generate"]
    )
    # Unknown models fall back to the raw budget rather than failing.
    assert (
        resolve_output_budget("spec.generate", provider="anthropic", model="nope")
        == OUTPUT_TOKEN_BUDGETS["spec.generate"]
    )


def test_chunk_output_budgets_are_fixed_and_model_clamped(monkeypatch) -> None:
    route = MagicMock()
    route.provider = "anthropic"
    route.model = "claude-opus-4-8"
    spec_chunk = _chunk_specs_for_stage("spec")[0]
    plan_chunk = _chunk_specs_for_stage("plan")[0]
    harness_contract, harness_files = _chunk_specs_for_stage("harness")
    tasks_chunk = _chunk_specs_for_stage("tasks")[0]

    # Every chunk uses the operation's source-of-truth budget. The prior hardcoded
    # 32768 silently contradicted OUTPUT_TOKEN_BUDGETS and left no usable repair
    # headroom for reasoning-heavy models.
    assert _chunk_output_budget("spec", spec_chunk, route) == 49_152
    assert _chunk_output_budget("plan", plan_chunk, route) == 49_152
    assert _chunk_output_budget("tasks", tasks_chunk, route) == 49_152
    assert _chunk_output_budget("harness", harness_contract, route) == 49_152
    assert _chunk_output_budget("harness", harness_files, route) == 49_152

    route.provider = "google"
    route.model = "gemini-3.5-flash-lite"
    assert _chunk_output_budget("spec", spec_chunk, route) == 8_192


def test_settings_reject_generation_bounds_outside_contract() -> None:
    from pydantic import ValidationError

    import config

    with pytest.raises(ValidationError, match="between 300 and 3600"):
        config.Settings(stage_generation_deadline_seconds=299)
    with pytest.raises(ValidationError, match="cannot exceed the call timeout"):
        config.Settings(stage_provider_idle_timeout_seconds=241)
    with pytest.raises(ValidationError, match="at least 45"):
        config.Settings(stage_retry_min_remaining_seconds=44)
    with pytest.raises(ValidationError, match="PROVIDER_CALLS_PER_PROCESS"):
        config.Settings(max_concurrent_provider_calls_per_process=0)
    with pytest.raises(ValidationError, match="PLAN_CHUNKS_PER_GENERATION"):
        config.Settings(max_concurrent_plan_chunks_per_generation=5)
    with pytest.raises(ValidationError, match="SAME_PROVIDER_FALLBACK"):
        config.Settings(stage_same_provider_fallback_timeout_seconds=571)
    with pytest.raises(ValidationError, match="smaller than"):
        config.Settings(
            stage_generation_deadline_seconds=300,
            stage_generation_finalise_reserve_seconds=30,
            stage_retry_min_remaining_seconds=270,
        )
    with pytest.raises(ValidationError, match="must be 1..270"):
        config.Settings(
            stage_generation_deadline_seconds=300,
            stage_generation_finalise_reserve_seconds=30,
            stage_provider_call_timeout_seconds=271,
        )


def test_call_cap_cannot_exceed_the_provider_budget_the_deadline_grants() -> None:
    """A call cap above (deadline - finalise reserve) is a bound the run can
    never reach: the watchdog takes min(call_remaining, run_remaining), so the
    advertised cap silently becomes a lie and the real kill lands earlier.

    The run deadline is now long enough to leave a real alternate-provider
    attempt after the first call cap, instead of allowing one 270-second call to
    consume a 300-second run.
    """
    import config

    assert config.settings.stage_provider_call_timeout_seconds == 240
    budget = (
        config.settings.stage_generation_deadline_seconds
        - config.settings.stage_generation_finalise_reserve_seconds
    )
    assert config.settings.stage_provider_call_timeout_seconds <= budget

    # The validator enforces this dynamic budget-derived ceiling for every valid
    # deadline/reserve combination.


@pytest.mark.asyncio
async def test_watchdog_reuses_stop_waiter_and_closes_pending_stream():
    from services.pipeline.generation_runs import GenerationCancelledError

    event = asyncio.Event()
    control = MagicMock(event=event, provider_seconds_remaining=60)
    control.raise_if_stopped.side_effect = GenerationCancelledError()
    closed = asyncio.Event()

    async def events():
        try:
            yield "first"
            yield ""
            yield "second"
            event.set()
            await asyncio.Event().wait()
        finally:
            closed.set()

    with patch.object(event, "wait", wraps=event.wait) as wait:
        stream = _watchdog_stream(
            events(), stage_type="spec", provider="openai", control=control
        )
        assert await anext(stream) == "first"
        assert await anext(stream) == "second"
        with pytest.raises(GenerationCancelledError):
            await asyncio.wait_for(anext(stream), timeout=1)
        wait.assert_awaited_once()
    assert closed.is_set()
