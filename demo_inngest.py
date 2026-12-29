"""Reproduce silent memo output-swapping and post-write step replay on real inngest 0.5.21: python demo_inngest.py

Runs directly on the official `inngest` Python SDK (`inngest.experimental.mocked.trigger` and `inngest.Middleware`).
No external network calls or API keys are required.
"""

from __future__ import annotations

import asyncio
import importlib.metadata
import tempfile
from pathlib import Path

import inngest
from inngest.experimental import mocked

from replay_guard import (
    DuplicateStepDiagnostic,
    DurableStepGuard,
    make_replay_safety_middleware,
)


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

    # 4. Lost step response / worker crash after side effect -> DurableStepGuard runs side effect once
    step_guard = DurableStepGuard(tmp_dir / "steps.db")
    unguarded_charges = 0
    guarded_step_charges = 0

    def unguarded_write():
        nonlocal unguarded_charges
        unguarded_charges += 1
        return {"charge_id": f"ch_{unguarded_charges}"}

    def guarded_write():
        nonlocal guarded_step_charges
        guarded_step_charges += 1
        return {"charge_id": f"ch_{guarded_step_charges}"}

    # Simulate attempt 1 (HTTP response dropped before Inngest checkpoint) + attempt 2 replay
    unguarded_write()
    unguarded_write()
    r1 = step_guard.run_once("run_42", "charge-alice", guarded_write)
    r2 = step_guard.run_once("run_42", "charge-alice", guarded_write)

    # 5. Deterministic Event.id stamping via Middleware.before_send_events
    mw_inst = strict_mw(guarded_client, None)
    ev1 = inngest.Event(name="billing/invoice", data={"invoice_id": "inv_9", "cents": 1200})
    ev2 = inngest.Event(name="billing/invoice", data={"cents": 1200, "invoice_id": "inv_9"})
    default_id = ev1.id
    asyncio.run(mw_inst.before_send_events([ev1]))
    asyncio.run(mw_inst.before_send_events([ev2]))

    return {
        "sdk_version": importlib.metadata.version("inngest"),
        "plain_status": str(plain_res.status),
        "plain_charged": plain_charged,
        "plain_output": plain_res.output,
        "guarded_status": str(guarded_res.status),
        "guarded_error": str(guarded_res.error),
        "guarded_diags": len(diags),
        "fixed_status": str(fixed_res.status),
        "fixed_charged": sorted(fixed_charged),
        "fixed_output": fixed_res.output,
        "unguarded_charges": unguarded_charges,
        "guarded_step_charges": guarded_step_charges,
        "guarded_step_match": r1 == r2,
        "default_event_id": default_id,
        "stamped_ids_equal": bool(ev1.id) and ev1.id == ev2.id,
        "stamped_event_id": ev1.id,
    }


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        r = run_demo(Path(tmp))
    print(f"inngest {r['sdk_version']}, mocked.trigger + Middleware\n")
    print(f"SDK alone (reused step_id)       status={r['plain_status']}, charged={r['plain_charged']}, output={r['plain_output']}")
    print(f"With ReplaySafetyMiddleware      status={r['guarded_status']}, caught reused step_id ({r['guarded_diags']} diagnostic)")
    print(f"Fixed entity-scoped step_id      status={r['fixed_status']}, charged={r['fixed_charged']}, output={r['fixed_output']}")
    print(f"Lost step response replay        unguarded={r['unguarded_charges']} charges vs DurableStepGuard={r['guarded_step_charges']} charge (cached={r['guarded_step_match']})")
    print(f"Event.id before_send_events      default={r['default_event_id']!r} -> stamped={r['stamped_event_id']!r} (deterministic={r['stamped_ids_equal']})")
