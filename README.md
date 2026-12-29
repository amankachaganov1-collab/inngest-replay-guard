# inngest-replay-guard

An Inngest Python workflow loops over items and calls `ctx.step.run("charge", ...)`. Between step execution and replay, item
order shifts (an unordered `set`, a `SELECT` without `ORDER BY`, or a parallel race). `inngest` 0.5.21 silently auto-indexes
`"charge"` → `"charge:1"` with zero warnings — charging `alice` twice, skipping `bob`, returning `alice`'s receipt under
`bob`, and reporting `Status.COMPLETED`.

```
python demo_inngest.py
```

```
inngest 0.5.21, mocked.trigger + Middleware

SDK alone (reused step_id)       status=Status.COMPLETED, charged=['alice', 'alice'], output={'bob': 'receipt-for-alice', 'alice': 'receipt-for-alice'}
With ReplaySafetyMiddleware      status=Status.FAILED, caught reused step_id (5 diagnostic)
Fixed entity-scoped step_id      status=Status.COMPLETED, charged=['alice', 'bob'], output={'bob': 'receipt-for-bob', 'alice': 'receipt-for-alice'}
Lost step response replay        unguarded=2 charges vs DurableStepGuard=1 charge (cached=True)
Event.id before_send_events      default='' -> stamped='ev_aaaa5366142d802942616c9b7b621e0e' (deterministic=True)
```

The demo runs directly on the official `inngest` 0.5.21 Python SDK (`inngest.experimental.mocked.trigger` and `inngest.Middleware`).

## Why

Three documented durable-execution edges combine in Python workflows:

1. **Silent step-ID auto-indexing in `inngest-py`:** `StepIDCounter` in `inngest/_internal/step_lib/base.py` silently turns
   reused IDs into `step_id:1`, `step_id:2` without emitting any warning in Python (unlike the TypeScript SDK's
   `AUTOMATIC_PARALLEL_INDEXING` warning — and `inngest/inngest#5091` notes even the JS TestEngine hid it).
2. **Post-write crashes / lost step responses:** Inngest's own docs warn both in
   [error handling](https://www.inngest.com/docs/guides/error-handling) (*"inserting a new user can create duplicates if the
   first write succeeded but the response timed out"*) and
   [checkpointing](https://www.inngest.com/docs/setup/checkpointing) (*"buffered steps that are not checkpointed may be lost
   if your server is not gracefully terminated"*).
3. **Opt-in event deduplication:** `inngest.Event(name=..., data=...)` defaults `id=""`, bypassing Inngest's built-in event
   deduplication unless the caller remembers to supply a deterministic `id`.

## Use

```python
import inngest
from replay_guard import DurableStepGuard, make_replay_safety_middleware

ReplayMW = make_replay_safety_middleware(mode="strict", auto_event_id=True)
client = inngest.Inngest(app_id="billing", middleware=[ReplayMW])
step_guard = DurableStepGuard("/data/inngest_steps.db")

@client.create_function(fn_id="charge-batch", trigger=inngest.TriggerEvent(event="billing/batch"))
async def charge_batch(ctx: inngest.Context) -> dict:
    receipts = {}
    for user_id in ctx.event.data["user_ids"]:
        step_id = f"charge-{user_id}"  # unique entity-scoped step_id
        receipts[user_id] = await ctx.step.run(
            step_id,
            lambda uid=user_id, sid=step_id: step_guard.run_once(
                ctx.run_id, sid, lambda: charge_gateway(uid)
            ),
        )
    return receipts
```

Health check for cron or monitoring:

```
python replay_guard.py status /data/inngest_steps.db
```

Exits `0` when no steps are `unknown` or `pending`, `1` when any step needs downstream reconciliation, `2` if the database file is missing.

## What it promises

1. **Catches reused `step_id`s in `mocked.trigger` and production** via an official `inngest.Middleware` (`mode="strict"` raises `DuplicateStepIDError` as a `NonRetriableError`; `mode="warn"` records structured diagnostics).
2. **Enforces deterministic `Event.id`s** in `before_send_events` (either auto-stamping canonical SHA-256 IDs or rejecting untagged events when `require_event_id=True`).
3. **At-most-once step side effects** via `DurableStepGuard` (SQLite WAL `BEGIN IMMEDIATE` keyed by `(run_id, step_id)`): caches committed results, retries deterministic `4xx`, and fails closed (`UNKNOWN`) on timeouts/`5xx`/crashes.

## Limits

- `ReplaySafetyMiddleware` wraps `ctx.step._step_id_counter.increment`, an internal SDK attribute on `inngest` 0.5.21; the clean upstream fix is an official strict/warn flag inside `inngest-py`'s `StepIDCounter` and `mocked.trigger`.
- `DurableStepGuard` assumes the worker has access to a shared durable SQLite path (or equivalent transactional store) across retries of the same `(run_id, step_id)`.
- Tested against the real `inngest` 0.5.21 SDK locally using `inngest.experimental.mocked.trigger`. Not run against live Inngest Cloud.

## Tests

```
pip install pytest inngest==0.5.21
python -m pytest
python break_it.py
```

16 unit/concurrency/CLI tests + 5 live `inngest 0.5.21` SDK tests (`21 passed`). `break_it.py` mutates `replay_guard.py` in
26 ways, one line at a time, and verifies the test suite catches every break (`26 breaks, 0 missed`).

Python 3.11+, `replay_guard.py` uses only the standard library (integrates with `inngest.Middleware` when installed). Not
affiliated with Inngest. Built with an AI coding agent. MIT license.
