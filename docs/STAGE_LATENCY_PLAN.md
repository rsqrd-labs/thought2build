# Stage Generation Latency Reduction Plan

## Summary

- Target p90 end-to-end stage generation under 120 seconds; p95 over 180 seconds is a regression signal.
- Core stages use mandatory dependency-wave chunking and prompt caching. The
  durable worker lifecycle uses a 600-second default run deadline and a shorter
  per-attempt cap that preserves alternate-provider retry time.
- Output budgets remain operation/model-scoped; one provider limit-stop repair
  may increase the output budget to the model's declared ceiling.

## Implemented V1 Changes

- `core_generation_low_reasoning` gates operation-aware request policy for primary stage-generation calls only.
- Low policy applies only to `spec.generate`, `plan.generate`, `harness.generate`, `tasks.generate`, and `regenerate.full`.
- Effective low policy:
  - Anthropic Haiku: `reasoning_effort="low"`
  - OpenAI Mini: `reasoning_effort="low"`
  - Google Flash: `thinking_level="low"`
- Mid/strong escalation, judge/eval, clarify, refine, batch eval, storyboard, critic regenerate, harness patch, and increment paths keep catalog policy for v1.
- `get_llm(provider, model, *, operation=None, bypass_circuit=False)` caches adapters by `(provider, model, operation or "catalog", key_fingerprint)` so low core-stage policy cannot leak to non-core calls on the same model.
- Provider limit stops are classified as `model_overproduction`, persisted as a
  safe blocked partial, and refunded without another LLM call.
- Non-limit depth and traceability issues remain advisory findings.
- `llm_cost_events` metadata now includes populated `retry_count` and `repair_count`.
- Prometheus includes `thought2build_pipeline_stage_end_to_end_duration_seconds{stage_type,provider,outcome}` for end-to-end stage wall time.

## Measuring queued generation

Use the worker's structured logs on deployments where only the API exposes
Prometheus. Join `stage.generation_timing` to `llm.cost_recorded` by
`generation_run_id`. Group by `provider_request_id` to identify individual
attempts and by `chunk` to find repeated calls. A provider can change on
retry. Compare like stages, models and input sizes. Track successful drafts,
blocked drafts and timeouts alongside spend.

| Worker metric (prefix `thought2build_pipeline_`) | Interpretation |
| --- | --- |
| `stage_end_to_end_duration_seconds` | Successful runs span durable run creation through the version commit, excluding subsequent eval and cache work. Older samples measured only the worker pipeline and included follow-up work. |
| `phase_duration_seconds` | `pickup_age` includes prior attempts after a worker restart. `preflight` includes research and prompt building when needed. `validation` and `persistence` measure completed phases. `provider_wait` measures local concurrency contention per attempt. `first_text` excludes empty keepalives. |
| `attempt_prompt_tokens` | Estimated system and user input per dispatch, including prior chunks and retries. Provider usage remains the billing reference. |
| `attempt_cost_usd_total` | Estimated generation spend split into initial calls, retries and repairs. Repair takes precedence when both counters are positive. |
| `unpriced_attempts_total` | Recorded attempts with no price estimate. Treat reported spend as incomplete when this increases. |

The run summary covers jobs that enter generation. Phase times overlap, so
use elapsed time for latency percentiles. Compare cached input and cache
writes before inferring savings from the Anthropic prefix split. Parallel
requests can reach the provider before the cache is warm.

Deploy API and workers from the same generation bundle. The worker checks
the frozen input identity before reusing a prepared prompt. Drain active
jobs before switching releases to avoid a bundle mismatch.

## Checkpoints and resumes

Each completed section takes one PostgreSQL statement to save the text and
increment progress. Only new inserts advance the count. A duplicate keeps
the first result, and the worker rolls back a late write if the run stopped.

A resume checks the draft version, input identity and ordered section plan.
PostgreSQL copies the prepared prompt and matching sections into the new
run before the API queues it. New Redis jobs omit saved section text.
Workers still accept older jobs with `resume_content` and skip sections
already saved on the run. An unavailable resume returns a preflight error
without charging for regeneration. No schema change is required.

## Development Rollout

- No canary deployment: the app is in development.
- Rollout order:
  1. Implement behind flags.
  2. Run targeted automated tests.
  3. Rebuild and run locally.
  4. Execute one full Spec -> Plan -> Harness -> Tasks generation flow.
  5. Inspect `llm_cost_events` and Prometheus metrics.
  6. Keep `core_generation_low_reasoning=true` in development if acceptance criteria pass.
- Reasoning-policy rollback is config-only:
  - Set `core_generation_low_reasoning=false` to restore catalog reasoning/thinking.
- Durable lifecycle, dependency waves, checkpointing, and no-auto-repair are
  correctness invariants and intentionally have no compatibility flags.

## Verification

Run the latency query after a local full generation:

```sql
select operation, stage_type, model,
       count(*) as calls,
       round(avg(latency_ms)/1000.0,1) as avg_s,
       max(latency_ms)/1000 as max_s,
       round(avg(output_tokens)) as avg_out_tok,
       round(avg(reasoning_tokens)) as avg_reasoning_tok,
       sum(case when stopped_by_limit then 1 else 0 end) as limit_stops
from llm_cost_events
where latency_ms is not null and created_at > now() - interval '1 day'
group by operation, stage_type, model
order by calls desc;
```

Acceptance:

- p90 stage duration < 120s.
- Lower reasoning/output-token tail.
- No increase in `stopped_by_limit`.
- No quality-outcome regression in local/golden validation.
- `thought2build_pipeline_completion_repairs_total{outcome="skipped_at_ceiling"}` only rises on ceiling-bound provider limit stops.

## Deferred

- Do not lower output budgets in v1.
- Run `scripts/analyze_output_budgets.py` only after low-reasoning telemetry lands.
