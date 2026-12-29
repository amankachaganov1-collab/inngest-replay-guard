"""Reproduce silent memo output-swapping and post-write step replay on real inngest 0.5.21: python demo_inngest.py

Runs on the official `inngest` Python SDK: `inngest.experimental.mocked.trigger` for the replay order, and the request
handler from `inngest.digital_ocean.serve` for the lost response. No network calls or API keys are required.
"""

from __future__ import annotations

import hashlib
import importlib.metadata
import json
import logging
import tempfile
from pathlib import Path
from types import SimpleNamespace

import inngest
import inngest.digital_ocean
from inngest.experimental import mocked

from replay_guard import (
    DuplicateStepDiagnostic,
    DurableStepGuard,
    make_replay_safety_middleware,
)


def call_sdk(serve, run_id: str, steps: dict | None = None) -> dict:
    """Send the SDK the request that the Inngest server sends. `steps` are the results it has saved so far."""
    event = {"name": "billing/one", "data": {}, "id": "e1", "ts": 1}
    body = {
        "ctx": {"attempt": 0, "disable_immediate_execution": False, "run_id": run_id, "stack": {"stack": []}},
        "event": event,
        "events": [event],
        "steps": steps or {},
        "use_api": False,
    }
    http = {"method": "POST", "headers": {}, "path": "", "queryString": "fnId=shop-charge&stepId=step", "body": json.dumps(body)}
    return serve({"http": http}, SimpleNamespace(api_host="http://127.0.0.1", function_name="/fn"))


def lost_response(guard: DurableStepGuard | None) -> dict:
    """The step ran, its HTTP response was lost, so the server sends the same request again."""
    client = inngest.Inngest(app_id="shop", is_production=False, logger=logging.getLogger("demo.quiet"))
    charges: list[str] = []

    @client.create_function(fn_id="charge", trigger=inngest.TriggerEvent(event="billing/one"))
    def charge(ctx: inngest.ContextSync) -> object:
        def gateway() -> dict:
            charges.append("alice")
            return {"charge_id": f"ch_{len(charges)}"}

        if guard is None:
            return ctx.step.run("charge-alice", gateway)
        return ctx.step.run("charge-alice", lambda: guard.run_once(ctx.run_id, "charge-alice", gateway))

    serve = inngest.digital_ocean.serve(client, [charge])
    replies = [call_sdk(serve, "run_42") for _ in range(2)]
    return {"charges": len(charges), "codes": [r["statusCode"] for r in replies], "same_reply": replies[0]["body"] == replies[1]["body"]}


def strict_on_real_handler() -> dict:
    """A sync function reuses a step ID. The real handler must run the first step, then stop and ask for no retry."""
    client = inngest.Inngest(
        app_id="shop",
        is_production=False,
        logger=logging.getLogger("demo.quiet"),
        middleware=[make_replay_safety_middleware(mode="strict")],
    )

    @client.create_function(fn_id="charge", trigger=inngest.TriggerEvent(event="billing/one"))
    def charge(ctx: inngest.ContextSync) -> None:
        for user in ("alice", "bob"):
            ctx.step.run("charge", lambda name=user: charged.append(name))

    charged: list[str] = []
    serve = inngest.digital_ocean.serve(client, [charge])
    first = call_sdk(serve, "run_43")
    second = call_sdk(serve, "run_43", {hashlib.sha1(b"charge").hexdigest(): {"data": None}})
    headers = {k.lower(): v for k, v in second["headers"].items()}
    return {
        "first_code": first["statusCode"],
        "code": second["statusCode"],
        "no_retry": headers.get("x-inngest-no-retry"),
        "body": str(second["body"]),
        "charged": charged,
    }


def run_demo(tmp_dir: Path) -> dict:
    # 1. SDK alone: reused step_id "charge" in a loop whose order shifts between execution and replay
    # (e.g. unordered set or SQL SELECT without ORDER BY)
    plain_client = mocked.Inngest(app_id="plain")
    plain_calls = 0
    plain_charged: list[str] = []

    @plain_client.create_function(fn_id="charge-batch", trigger=inngest.TriggerEvent(event="billing/batch"))
    async def plain_fn(ctx: inngest.Context) -> dict:
        nonlocal plain_calls
        plain_calls += 1
        users = ["alice", "bob"] if plain_calls <= 2 else ["bob", "alice"]
        receipts = {}
        for u in users:
            def do_charge(user=u):
                plain_charged.append(user)
                return f"receipt-for-{user}"
            receipts[u] = await ctx.step.run("charge", do_charge)
        return receipts

    plain_res = mocked.trigger(plain_fn, inngest.Event(name="billing/batch", data={}), plain_client)

    # 2. Same function protected by ReplaySafetyMiddleware(mode="strict")
    diags: list[DuplicateStepDiagnostic] = []
    strict_mw = make_replay_safety_middleware(mode="strict", diagnostics=diags)
    guarded_client = mocked.Inngest(app_id="guarded", middleware=[strict_mw])
    guarded_calls = 0
    guarded_charged: list[str] = []

    @guarded_client.create_function(fn_id="charge-batch", trigger=inngest.TriggerEvent(event="billing/batch"))
    async def guarded_fn(ctx: inngest.Context) -> dict:
        nonlocal guarded_calls
        guarded_calls += 1
        users = ["alice", "bob"] if guarded_calls <= 2 else ["bob", "alice"]
        receipts = {}
        for u in users:
            def do_charge(user=u):
                guarded_charged.append(user)
                return f"receipt-for-{user}"
            receipts[u] = await ctx.step.run("charge", do_charge)
        return receipts

    guarded_res = mocked.trigger(guarded_fn, inngest.Event(name="billing/batch", data={}), guarded_client)

    # 3. Fixed function with entity-scoped step_id ("charge-{u}") -> passes strict middleware cleanly
    fixed_diags: list[DuplicateStepDiagnostic] = []
    fixed_mw = make_replay_safety_middleware(mode="strict", diagnostics=fixed_diags)
    fixed_client = mocked.Inngest(app_id="fixed", middleware=[fixed_mw])
    fixed_calls = 0
    fixed_charged: list[str] = []

    @fixed_client.create_function(fn_id="charge-batch-fixed", trigger=inngest.TriggerEvent(event="billing/batch"))
    async def fixed_fn(ctx: inngest.Context) -> dict:
        nonlocal fixed_calls
        fixed_calls += 1
        users = ["alice", "bob"] if fixed_calls <= 2 else ["bob", "alice"]
        receipts = {}
        for u in users:
            def do_charge(user=u):
                fixed_charged.append(user)
                return f"receipt-for-{user}"
            receipts[u] = await ctx.step.run(f"charge-{u}", do_charge)
        return receipts

    fixed_res = mocked.trigger(fixed_fn, inngest.Event(name="billing/batch", data={}), fixed_client)

    # 4. Lost step response: the real SDK handler gets the same request twice
    unguarded = lost_response(None)
    guarded_step = lost_response(DurableStepGuard(tmp_dir / "steps.db"))

    # 5. Deterministic Event.id stamping via Middleware.before_send_events
    #    built only from the fields you name; an event type you did not list is left alone
    mw_inst = make_replay_safety_middleware(event_id_fields={"billing/invoice": ("invoice_id",)})(guarded_client, None)
    ev1 = inngest.Event(name="billing/invoice", data={"invoice_id": "inv_9", "cents": 1200})
    ev2 = inngest.Event(name="billing/invoice", data={"invoice_id": "inv_9", "cents": 1200, "sent_at": "retry"})
    topup = inngest.Event(name="wallet/topup", data={"amount": 10})
    default_id = ev1.id
    mw_inst.before_send_events([ev1])
    mw_inst.before_send_events([ev2, topup])

    return {
        "sdk_version": importlib.metadata.version("inngest"),
        "plain_status": str(plain_res.status),
        "plain_charged": plain_charged,
        "plain_output": plain_res.output,
        "guarded_status": str(guarded_res.status),
        "guarded_error": str(guarded_res.error),
        "guarded_diags": len(diags),
        "guarded_charged": guarded_charged,
        "strict_handler": strict_on_real_handler(),
        "fixed_status": str(fixed_res.status),
        "fixed_charged": sorted(fixed_charged),
        "fixed_output": fixed_res.output,
        "unguarded": unguarded,
        "guarded_step": guarded_step,
        "default_event_id": default_id,
        "stamped_ids_equal": bool(ev1.id) and ev1.id == ev2.id,
        "stamped_event_id": ev1.id,
        "unlisted_event_id": topup.id,
    }


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        r = run_demo(Path(tmp))
    print(f"inngest {r['sdk_version']}, mocked.trigger + Middleware\n")
    print(f"SDK alone (reused step_id)       status={r['plain_status']}, charged={r['plain_charged']}, output={r['plain_output']}")
    print(f"With ReplaySafetyMiddleware      status={r['guarded_status']}, charged={r['guarded_charged']}, stopped before the second charge")
    print(f"Fixed entity-scoped step_id      status={r['fixed_status']}, charged={r['fixed_charged']}, output={r['fixed_output']}")
    print(f"Lost response, same request x2   SDK alone={r['unguarded']['charges']} charges, with DurableStepGuard={r['guarded_step']['charges']} charge (same reply={r['guarded_step']['same_reply']})")
    print(f"Event.id before_send_events      default={r['default_event_id']!r} -> stamped={r['stamped_event_id']!r} (same for a resend={r['stamped_ids_equal']})")
