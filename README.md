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
With ReplaySafetyMiddleware      status=Status.FAILED, charged=['alice'], stopped before the second charge
Fixed entity-scoped step_id      status=Status.COMPLETED, charged=['alice', 'bob'], output={'bob': 'receipt-for-bob', 'alice': 'receipt-for-alice'}
Lost response, same request x2   SDK alone=2 charges, with DurableStepGuard=1 charge (same reply=True)
Event.id before_send_events      default='' -> stamped='ev_0551429cb7b0fe8b07f08eafef8349fd' (same for a resend=True)
```

The demo runs on the official `inngest` 0.5.21 Python SDK. The first three rows use `inngest.experimental.mocked.trigger`. The
lost-response row sends the same request twice to the SDK's own request handler (`inngest.digital_ocean.serve`), as the
Inngest server does when a reply is lost.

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

ReplayMW = make_replay_safety_middleware(
    mode="strict",
    event_id_fields={"billing/invoice": ("invoice_id",)},  # which fields make two events "the same"
)
client = inngest.Inngest(app_id="billing", middleware=[ReplayMW])
step_guard = DurableStepGuard("/data/inngest_steps.db")

@client.create_function(fn_id="charge-batch", trigger=inngest.TriggerEvent(event="billing/batch"))
async def charge_batch(ctx: inngest.Context) -> dict:
    receipts = {}
    for user_id in ctx.event.data["user_ids"]:
        step_id = f"charge-{user_id}"  # unique entity-scoped step_id
        receipts[user_id] = await ctx.step.run(
            step_id,
            lambda uid=user_id, sid=step_id: step_guard.run_once_async(
                ctx.run_id, sid, lambda: charge_gateway(uid)
            ),
        )
    return receipts
```

`charge_gateway` is async here. In a synchronous function use `run_once`.

Health check for cron or monitoring:

```
python replay_guard.py status /data/inngest_steps.db
```

Exits `0` when no steps are `unknown` or `pending`, `1` when any step needs downstream reconciliation, `2` if the database file is missing.

## What it promises

1. **Catches reused `step_id`s** via the SDK's `inngest.MiddlewareSync`, in sync and async functions. `mode="strict"` raises
   `DuplicateStepIDError` as a `NonRetriableError`, and the real handler then asks the server not to retry. `mode="warn"`
   records diagnostics. If a future SDK hides its step counter, strict mode fails loudly instead of checking nothing.
2. **Gives events a deterministic `Event.id`** in `before_send_events`, built only from the fields you list for that event
   name. Other events are left alone, or rejected with `require_event_id=True`. It never guesses from the whole payload:
   Inngest drops a repeated ID for 24 hours, so two real top-ups of the same amount would become one.
3. **At-most-once step side effects** via `DurableStepGuard` (SQLite WAL `BEGIN IMMEDIATE` keyed by `(run_id, step_id)`): saves results, allows a retry after a clear `4xx`, and refuses to repeat a step after a timeout, `409`, `5xx` or crash.

## Limits

- Strict mode stops the run at the second use of an ID. The first step has already run by then: in the demo `alice` is charged
  once and `bob` is not. It is a tool for finding the mistake early, not for repairing the run.
- `mocked.trigger` retries even a `NonRetriableError`. The real handler does not.
- After an unknown outcome Inngest still retries the function. Each retry is refused, and the run fails. A person then checks
  the payment provider.
- `ReplaySafetyMiddleware` wraps `ctx.step._step_id_counter.increment`, an internal SDK attribute on `inngest` 0.5.21; the clean upstream fix is an official strict/warn flag inside `inngest-py`'s `StepIDCounter` and `mocked.trigger`.
- `DurableStepGuard` assumes the worker has access to a shared durable SQLite path (or equivalent transactional store) across retries of the same `(run_id, step_id)`.
- Tested against the real `inngest` 0.5.21 SDK locally, with `mocked.trigger` and the SDK's request handler. Not run against live Inngest Cloud.

## Tests

```
pip install pytest inngest==0.5.21
python -m pytest
python break_it.py
```

22 unit/concurrency/CLI tests + 6 tests on the real `inngest` 0.5.21 SDK (`28 passed`). `break_it.py` breaks `replay_guard.py`
in 34 ways, one at a time, and checks whether the tests notice (`34 breaks, 0 missed`).

## Fixed on 30 December 2026

The first version stamped every event with a hash of its whole payload by default, so two real events with equal data became
one. Its middleware was async, and the SDK rejects async middleware in every synchronous function. An async step body was
never run and left the step locked. The old lost-response row only called a Python function twice, without the SDK. All 21
tests were green. Each case now has a test.

Python 3.11+, `replay_guard.py` uses only the standard library (integrates with `inngest.MiddlewareSync` when installed). Not
affiliated with Inngest. Built with an AI coding agent. MIT license.
