import asyncio
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

import replay_guard as rg
from replay_guard import (
    COMMITTED,
    FAILED,
    PENDING,
    UNKNOWN,
    DuplicateStepDiagnostic,
    DuplicateStepIDError,
    DurableStepGuard,
    MissingEventIDError,
    UnknownStepOutcomeError,
    UnsupportedSDKError,
    deterministic_event_id,
    make_replay_safety_middleware,
    stamp_events,
)


class FakeHTTPError(RuntimeError):
    def __init__(self, status_code: int, message: str = "err") -> None:
        super().__init__(message)
        self.status_code = status_code


class FakeCounter:
    def __init__(self) -> None:
        self.counts: dict[str, int] = {}

    def increment(self, hashed_id: str) -> int:
        self.counts[hashed_id] = self.counts.get(hashed_id, 0) + 1
        return self.counts[hashed_id]


@pytest.fixture
def guard(tmp_path):
    return DurableStepGuard(tmp_path / "steps.db")


def test_deterministic_event_id_canonical_and_field_scoped():
    a = deterministic_event_id("billing/paid", {"b": 2, "a": 1})
    b = deterministic_event_id("billing/paid", {"a": 1, "b": 2})
    c = deterministic_event_id("billing/paid", {"a": 1, "b": 3})
    assert a == b and a != c and a.startswith("ev_")

    f1 = deterministic_event_id("billing/paid", {"invoice_id": "inv_1", "ts": 100}, id_fields=("invoice_id",))
    f2 = deterministic_event_id("billing/paid", {"invoice_id": "inv_1", "ts": 999}, id_fields=("invoice_id",))
    assert f1 == f2

    with pytest.raises(ValueError, match="non-empty"):
        deterministic_event_id("  ", {"a": 1})
    with pytest.raises(ValueError, match="dict"):
        deterministic_event_id("x", ["not-a-dict"], id_fields=("a",))
    with pytest.raises(ValueError, match="missing"):
        deterministic_event_id("x", {"other": 1}, id_fields=("invoice_id",))
    # one field of two is not enough: line A and line B of one invoice would share an id
    with pytest.raises(ValueError, match="line_id"):
        deterministic_event_id("x", {"invoice_id": "inv_1", "line": "A"}, id_fields=("invoice_id", "line_id"))
    with pytest.raises(ValueError):
        deterministic_event_id("x", {"a": 1}, id_fields=())


def test_stamp_events_preserves_existing_stamps_missing_and_enforces_required():
    ev_keep = SimpleNamespace(name="a/b", data={"x": 1}, id="custom-123")
    ev_empty = SimpleNamespace(name="a/b", data={"x": 1}, id="")
    ids = stamp_events([ev_keep, ev_empty], event_id_fields={"a/b": ("x",)})
    assert ids[0] == "custom-123" and ev_keep.id == "custom-123"
    assert ev_empty.id.startswith("ev_") and ids[1] == ev_empty.id

    ev_missing = SimpleNamespace(name="a/b", data={"x": 1}, id="")
    with pytest.raises(MissingEventIDError):
        stamp_events([ev_missing], require_event_id=True)
    stamp_events([ev_missing], require_event_id=True, event_id_fields={"a/b": ("x",)})
    assert ev_missing.id == ev_empty.id


def test_two_genuine_events_with_the_same_payload_are_not_merged_by_default():
    """Inngest drops a repeated id for 24 hours. Two equal top-ups must not become one unless the owner says so."""
    mw = make_replay_safety_middleware()(None, None)
    first, second = (SimpleNamespace(name="wallet/topup", data={"user": "u1", "amount": 10}, id="") for _ in range(2))
    mw.before_send_events([first, second])
    assert first.id == second.id == ""


def test_middleware_strict_and_warn_modes():
    with pytest.raises(ValueError, match="strict"):
        make_replay_safety_middleware(mode="invalid")

    diags_strict: list[DuplicateStepDiagnostic] = []
    mw_cls = make_replay_safety_middleware(mode="strict", diagnostics=diags_strict)
    mw = mw_cls(None, None)
    counter = FakeCounter()
    ctx = SimpleNamespace(step=SimpleNamespace(_step_id_counter=counter), run_id="run_1")
    fn = SimpleNamespace(id="my-fn")

    mw.transform_input(ctx, fn, None)
    assert counter.increment("step_a") == 1
    with pytest.raises(DuplicateStepIDError, match="step_a"):
        counter.increment("step_a")
    assert len(diags_strict) == 1 and diags_strict[0].count == 2 and diags_strict[0].run_id == "run_1"

    diags_warn: list[DuplicateStepDiagnostic] = []
    warn_cls = make_replay_safety_middleware(mode="warn", diagnostics=diags_warn)
    warn_mw = warn_cls(None, None)
    counter2 = FakeCounter()
    ctx2 = SimpleNamespace(step=SimpleNamespace(_step_id_counter=counter2), run_id="run_2")
    warn_mw.transform_input(ctx2, fn, None)
    assert counter2.increment("step_b") == 1
    assert counter2.increment("step_b") == 2
    assert len(diags_warn) == 1 and diags_warn[0].step_id == "step_b"


def test_middleware_before_send_events_respects_field_map_and_require_mode():
    auto_mw = make_replay_safety_middleware(event_id_fields={"x/y": ("k",)})(None, None)
    ev1 = SimpleNamespace(name="x/y", data={"k": 1}, id="")
    auto_mw.before_send_events([ev1])
    assert ev1.id.startswith("ev_")

    req_mw = make_replay_safety_middleware(require_event_id=True)(None, None)
    ev2 = SimpleNamespace(name="x/y", data={"k": 1}, id="")
    with pytest.raises(MissingEventIDError):
        req_mw.before_send_events([ev2])

    ev3 = SimpleNamespace(name="other/event", data={"k": 1}, id="")
    auto_mw.before_send_events([ev3])
    assert ev3.id == ""


def test_unknown_sdk_internals_are_reported_not_ignored():
    """If a new SDK renames its counter, strict mode must fail loudly instead of checking nothing."""
    ctx = SimpleNamespace(step=SimpleNamespace(), run_id="r")
    fn = SimpleNamespace(id="f")
    with pytest.raises(UnsupportedSDKError):
        make_replay_safety_middleware(mode="strict")(None, None).transform_input(ctx, fn, None)
    with pytest.warns(RuntimeWarning, match="cannot be checked"):
        make_replay_safety_middleware(mode="warn")(None, None).transform_input(ctx, fn, None)


def test_async_step_runs_once_and_replays(guard):
    calls = []

    async def charge():
        calls.append(1)
        await asyncio.sleep(0)
        return {"receipt": "r1"}

    first = asyncio.run(guard.run_once_async("run_a", "charge", charge))
    second = asyncio.run(guard.run_once_async("run_a", "charge", charge))
    assert first == second == {"receipt": "r1"} and calls == [1]

    async def times_out():
        calls.append(2)
        raise TimeoutError("lost")

    for _ in range(2):
        with pytest.raises(UnknownStepOutcomeError):
            asyncio.run(guard.run_once_async("run_a", "refund", times_out))
    assert calls == [1, 2]

    async def rejected():
        raise FakeHTTPError(422, "bad currency")

    with pytest.raises(FakeHTTPError):
        asyncio.run(guard.run_once_async("run_a", "payout", rejected))
    assert guard.summary() == {COMMITTED: 1, UNKNOWN: 1, PENDING: 0, FAILED: 1}


def test_async_function_given_to_the_sync_method_is_refused_and_can_still_run(guard):
    calls = []

    async def charge():
        calls.append(1)
        return "ok"

    with pytest.raises(TypeError, match="run_once_async"):
        guard.run_once("run_m", "charge", charge)
    assert calls == [] and guard.summary()[FAILED] == 1  # nothing was sent, so the step is not locked
    assert asyncio.run(guard.run_once_async("run_m", "charge", charge)) == "ok"


def test_result_that_is_not_json_is_never_run_again(guard):
    calls = []

    def effect():
        calls.append(1)
        return object()

    with pytest.raises(UnknownStepOutcomeError, match="not JSON"):
        guard.run_once("run_j", "s", effect)
    assert guard.summary()[UNKNOWN] == 1
    with pytest.raises(UnknownStepOutcomeError, match="refusing"):
        guard.run_once("run_j", "s", effect)
    assert calls == [1]


def test_durable_step_guard_runs_once_and_caches_replay(guard):
    calls = 0

    def side_effect():
        nonlocal calls
        calls += 1
        return {"receipt": "rcpt_1", "amount": 500}

    r1 = guard.run_once("run_1", "charge-alice", side_effect)
    r2 = guard.run_once("run_1", "charge-alice", side_effect)
    assert r1 == r2 == {"receipt": "rcpt_1", "amount": 500}
    assert calls == 1
    assert guard.summary() == {COMMITTED: 1, UNKNOWN: 0, PENDING: 0, FAILED: 0}


def test_durable_step_guard_rejects_blank_ids(guard):
    with pytest.raises(ValueError, match="run_id"):
        guard.run_once("  ", "step-1", lambda: 1)
    with pytest.raises(ValueError, match="step_id"):
        guard.run_once("run-1", "", lambda: 1)


def test_durable_step_guard_marks_ambiguous_errors_unknown_and_blocks_retry(guard):
    calls = 0

    def flaky():
        nonlocal calls
        calls += 1
        raise TimeoutError("downstream timeout")

    with pytest.raises(UnknownStepOutcomeError):
        guard.run_once("run_t", "charge", flaky)
    assert guard.summary()[UNKNOWN] == 1

    with pytest.raises(UnknownStepOutcomeError, match="refusing blind duplicate"):
        guard.run_once("run_t", "charge", lambda: "should-not-run")
    assert calls == 1


@pytest.mark.parametrize("code", [500, 502, 503, 504, 408, 409, 429])
def test_durable_step_guard_treats_5xx_and_rate_limits_as_unknown(guard, code):
    with pytest.raises(UnknownStepOutcomeError):
        guard.run_once("run_amb", f"step_{code}", lambda: (_ for _ in ()).throw(FakeHTTPError(code)))
    assert guard.summary()[UNKNOWN] == 1


def test_durable_step_guard_allows_retry_after_deterministic_4xx(guard):
    calls = 0

    def reject_then_ok():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise FakeHTTPError(422, "bad currency")
        return {"ok": True}

    with pytest.raises(FakeHTTPError):
        guard.run_once("run_4xx", "charge", reject_then_ok)
    assert guard.summary()[FAILED] == 1

    out = guard.run_once("run_4xx", "charge", reject_then_ok)
    assert out == {"ok": True} and calls == 2 and guard.summary()[COMMITTED] == 1


def test_durable_step_guard_concurrent_workers_execute_once(guard):
    calls = 0
    entered = threading.Event()
    release = threading.Event()

    def slow_effect():
        nonlocal calls
        calls += 1
        entered.set()
        release.wait(timeout=5)
        return "done"

    def worker(_):
        try:
            return guard.run_once("run_c", "charge-c", slow_effect)
        except UnknownStepOutcomeError:
            return "BLOCKED"

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(worker, i) for i in range(6)]
        assert entered.wait(timeout=5)
        time.sleep(0.05)
        release.set()
        outcomes = [f.result() for f in futs]

    assert calls == 1
    assert outcomes.count("done") >= 1
    assert all(x in ("done", "BLOCKED") for x in outcomes)


def test_status_cli_exit_codes(guard, tmp_path):
    def cli(path):
        r = subprocess.run([sys.executable, rg.__file__, "status", str(path)], capture_output=True, text=True)
        return r.returncode, r.stdout.strip()

    assert cli(tmp_path / "missing.db")[0] == 2
    assert cli(guard.db_path) == (0, "committed 0, unknown 0, pending 0, failed 0")

    guard.run_once("r1", "s1", lambda: "ok")
    assert cli(guard.db_path) == (0, "committed 1, unknown 0, pending 0, failed 0")

    with pytest.raises(UnknownStepOutcomeError):
        guard.run_once("r1", "s2", lambda: (_ for _ in ()).throw(TimeoutError("dropped")))
    assert cli(guard.db_path) == (1, "committed 1, unknown 1, pending 0, failed 0")
