"""Replay-safety middleware and durable side-effect guard for the Inngest Python SDK.

Protects Inngest Python workflows against three durability hazards:
1. Silent memo output-swapping when a step_id is reused across a loop or parallel group and item
   order changes between replays (inngest 0.5.21 silently auto-indexes `id` -> `id:1` with no warning).
2. Missing Event.id values (`Event.id` defaults to `""`), silently bypassing Inngest's 24h event dedup.
3. Post-side-effect retries when an external write succeeds inside `step.run(...)` but the worker
   crashes or the HTTP response back to Inngest drops before the step result is checkpointed.

Standard library only (integrates cleanly with `inngest.MiddlewareSync` when `inngest` is installed).
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import inspect
import json
import sqlite3
import sys
import time
import warnings
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping

COMMITTED, PENDING, UNKNOWN, FAILED = "committed", "pending", "unknown", "failed"
# 409 is not here: from a payment API it can mean "the first request is still running".
DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 422})

try:
    import inngest as _inngest

    # The sync base works for both kinds of functions. An async one makes the SDK reject every sync function.
    _MiddlewareBase: type[Any] = _inngest.MiddlewareSync
    _NonRetriableBase: type[Exception] = _inngest.NonRetriableError
except ImportError:  # pragma: no cover - stdlib-only usage without inngest installed
    class _MiddlewareBase:  # type: ignore[no-redef]
        def __init__(self, client: Any = None, raw_request: Any = None) -> None:
            self.client = client
            self.raw_request = raw_request

    _NonRetriableBase = RuntimeError


class DuplicateStepIDError(_NonRetriableBase):
    """Raised when a workflow reuses the same step_id in a single run under strict replay safety."""


class MissingEventIDError(ValueError):
    """Raised when an outgoing Event has no id under require_event_id=True."""


class UnsupportedSDKError(_NonRetriableBase):
    """Strict mode cannot see step IDs on this SDK version, so it refuses to pretend that it checks them."""


class UnknownStepOutcomeError(RuntimeError):
    """Raised when a side-effecting step may have succeeded before a timeout/5xx/crash."""


@dataclass(frozen=True)
class DuplicateStepDiagnostic:
    step_id: str
    count: int
    function_id: str
    run_id: str


def deterministic_event_id(name: str, data: Any, *, id_fields: tuple[str, ...] | None = None) -> str:
    """Compute a deterministic Inngest Event.id from event name + canonical payload (or selected fields)."""
    if not name or not str(name).strip():
        raise ValueError("event name must be non-empty")
    if id_fields is not None:
        if not isinstance(data, dict):
            raise ValueError("event data must be a dict when id_fields is specified")
        missing = [k for k in id_fields if k not in data]
        if missing or not id_fields:
            # Hashing the rest would give two different events one id, and Inngest would drop the second.
            raise ValueError(f"id_fields missing from event data: {missing!r}")
        payload = {"name": name, "fields": {k: data[k] for k in id_fields}}
    else:
        payload = {"name": name, "data": data}
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str).encode("utf-8")
    return "ev_" + hashlib.sha256(raw).hexdigest()[:32]


def stamp_events(
    events: list[Any],
    *,
    event_id_fields: Mapping[str, tuple[str, ...]] | None = None,
    require_event_id: bool = False,
) -> list[str]:
    """Give events a deterministic id built from the business fields listed for their name.

    Events with no listed fields are left alone. Inngest drops a repeated id for 24 hours, so guessing an id from the
    whole payload would silently lose the second of two genuine events that look the same.
    """
    stamped: list[str] = []
    for ev in events:
        existing = getattr(ev, "id", None)
        if existing and str(existing).strip():
            stamped.append(str(existing))
            continue
        fields = (event_id_fields or {}).get(getattr(ev, "name", ""))
        if fields is None:
            if require_event_id:
                raise MissingEventIDError(f"Event {getattr(ev, 'name', '')!r} has no id and no event_id_fields entry")
            stamped.append("")
            continue
        eid = deterministic_event_id(getattr(ev, "name", ""), getattr(ev, "data", {}), id_fields=tuple(fields))
        setattr(ev, "id", eid)
        stamped.append(eid)
    return stamped


def _wrap_step_counter(
    counter: Any,
    *,
    mode: str,
    function_id: str,
    run_id: str,
    diagnostics: list[DuplicateStepDiagnostic],
) -> None:
    if getattr(counter, "_replay_guard_wrapped", False):
        return
    orig_increment = counter.increment

    def guarded_increment(hashed_id: str) -> int:
        count = orig_increment(hashed_id)
        if count > 1:
            diag = DuplicateStepDiagnostic(
                step_id=str(hashed_id),
                count=int(count),
                function_id=function_id,
                run_id=run_id,
            )
            diagnostics.append(diag)
            if mode == "strict":
                raise DuplicateStepIDError(
                    f"Step ID {hashed_id!r} reused (count={count}) in function {function_id!r} (run={run_id!r}). "
                    "Include a stable entity key in step_id to prevent silent memo swaps on replay."
                )
        return count

    counter.increment = guarded_increment
    counter._replay_guard_wrapped = True


def make_replay_safety_middleware(
    *,
    mode: str = "strict",
    event_id_fields: Mapping[str, tuple[str, ...]] | None = None,
    require_event_id: bool = False,
    diagnostics: list[DuplicateStepDiagnostic] | None = None,
) -> type[Any]:
    """Build an `inngest.MiddlewareSync` class enforcing unique step IDs and deterministic Event IDs."""
    if mode not in ("strict", "warn"):
        raise ValueError("mode must be 'strict' or 'warn'")
    sink = diagnostics if diagnostics is not None else []

    class ReplaySafetyMiddleware(_MiddlewareBase):
        collected_diagnostics = sink

        def transform_input(self, ctx: Any, function: Any, steps: Any) -> None:
            step = getattr(ctx, "step", None)
            counter = getattr(step, "_step_id_counter", None)
            if not callable(getattr(counter, "increment", None)):
                message = "inngest SDK step counter not found; duplicate step IDs cannot be checked (tested on 0.5.21)"
                if mode == "strict":
                    raise UnsupportedSDKError(message)
                warnings.warn(message, RuntimeWarning, stacklevel=2)
                return
            fn_id = str(getattr(function, "id", getattr(function, "_opts", function)))
            run_id = str(getattr(ctx, "run_id", ""))
            _wrap_step_counter(
                counter,
                mode=mode,
                function_id=fn_id,
                run_id=run_id,
                diagnostics=sink,
            )

        def before_send_events(self, events: list[Any]) -> None:
            stamp_events(events, event_id_fields=event_id_fields, require_event_id=require_event_id)

    return ReplaySafetyMiddleware


def _status_code(exc: BaseException) -> int | None:
    code = getattr(exc, "status_code", None)
    if isinstance(code, int):
        return code
    resp = getattr(exc, "response", None)
    rc = getattr(resp, "status_code", None)
    return rc if isinstance(rc, int) else None


def _is_deterministic_rejection(exc: BaseException) -> bool:
    return _status_code(exc) in DETERMINISTIC_CLIENT_ERRORS


class DurableStepGuard:
    """SQLite WAL at-most-once ledger for side-effecting Inngest steps keyed by (run_id, step_id)."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    @contextlib.contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.db_path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        try:
            yield conn
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS step_commits (
                    commit_key TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    step_id TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('committed', 'pending', 'unknown', 'failed')),
                    result_json TEXT,
                    last_error TEXT,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS step_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    commit_key TEXT NOT NULL,
                    event TEXT NOT NULL,
                    detail TEXT NOT NULL DEFAULT '',
                    created_at REAL NOT NULL
                );
                """
            )

    def _log(self, conn: sqlite3.Connection, commit_key: str, event: str, detail: str = "") -> None:
        conn.execute(
            "INSERT INTO step_events (commit_key, event, detail, created_at) VALUES (?, ?, ?, ?)",
            (commit_key, event, detail, time.time()),
        )

    def summary(self) -> dict[str, int]:
        counts = {COMMITTED: 0, UNKNOWN: 0, PENDING: 0, FAILED: 0}
        with self._connect() as conn:
            for row in conn.execute("SELECT status, COUNT(*) AS c FROM step_commits GROUP BY status"):
                counts[row["status"]] = int(row["c"])
        return counts

    def events(self, commit_key: str | None = None) -> list[dict[str, Any]]:
        with self._connect() as conn:
            if commit_key is None:
                rows = conn.execute("SELECT commit_key, event, detail, created_at FROM step_events ORDER BY id").fetchall()
            else:
                rows = conn.execute(
                    "SELECT commit_key, event, detail, created_at FROM step_events WHERE commit_key = ? ORDER BY id",
                    (commit_key,),
                ).fetchall()
            return [dict(r) for r in rows]

    def _claim(self, run_id: str, step_id: str) -> tuple[str, bool, Any]:
        """Take the step for this caller. Returns (commit_key, already_done, saved_result)."""
        if not run_id or not run_id.strip():
            raise ValueError("run_id must be non-empty")
        if not step_id or not step_id.strip():
            raise ValueError("step_id must be non-empty")

        commit_key = f"{run_id.strip()}:{step_id.strip()}"
        now = time.time()

        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT status, result_json FROM step_commits WHERE commit_key = ?",
                (commit_key,),
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO step_commits (commit_key, run_id, step_id, status, result_json, last_error, updated_at) "
                    "VALUES (?, ?, ?, ?, NULL, NULL, ?)",
                    (commit_key, run_id.strip(), step_id.strip(), PENDING, now),
                )
                self._log(conn, commit_key, "claimed", step_id.strip())
                conn.execute("COMMIT")
                return commit_key, False, None
            if row["status"] == COMMITTED:
                saved = json.loads(row["result_json"]) if row["result_json"] is not None else None
                self._log(conn, commit_key, "replayed_cached", step_id.strip())
                conn.execute("COMMIT")
                return commit_key, True, saved
            if row["status"] == FAILED:
                conn.execute(
                    "UPDATE step_commits SET status = ?, last_error = NULL, updated_at = ? WHERE commit_key = ?",
                    (PENDING, now, commit_key),
                )
                self._log(conn, commit_key, "retried_after_rejection", step_id.strip())
                conn.execute("COMMIT")
                return commit_key, False, None
            self._log(conn, commit_key, "blocked_unknown_or_pending", row["status"])
            conn.execute("COMMIT")
            raise UnknownStepOutcomeError(
                f"Step {commit_key!r} is in {row['status']!r} state; refusing blind duplicate side effect."
            )

    def _finish(self, commit_key: str, status: str, event: str, *, result_json: str | None = None, error: str | None = None) -> None:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE step_commits SET status = ?, result_json = ?, last_error = ?, updated_at = ? WHERE commit_key = ?",
                (status, result_json, error, time.time(), commit_key),
            )
            self._log(conn, commit_key, event, error or "")
            conn.execute("COMMIT")

    def _record_error(self, commit_key: str, exc: Exception) -> None:
        """A clear rejection is saved as failed and may be retried. Anything else may have gone through."""
        err_text = f"{type(exc).__name__}: {exc}"
        if _is_deterministic_rejection(exc):
            self._finish(commit_key, FAILED, "failed_4xx", error=err_text)
            return
        self._finish(commit_key, UNKNOWN, "unknown_outcome", error=err_text)
        raise UnknownStepOutcomeError(
            f"Step {commit_key!r} failed ambiguously ({err_text}); check downstream before retry."
        ) from exc

    def _save(self, commit_key: str, result: Any) -> Any:
        try:
            encoded = json.dumps(result, ensure_ascii=False)
        except (TypeError, ValueError) as exc:
            # The side effect has happened; only its result cannot be stored. Never run it again.
            self._finish(commit_key, UNKNOWN, "result_not_json", error=str(exc))
            raise UnknownStepOutcomeError(
                f"Step {commit_key!r} ran, but its result is not JSON and cannot be replayed ({exc}). Return plain data."
            ) from exc
        self._finish(commit_key, COMMITTED, "committed", result_json=encoded)
        return result

    def run_once(self, run_id: str, step_id: str, fn: Callable[[], Any]) -> Any:
        """Execute a synchronous side-effecting step body at most once per (run_id, step_id)."""
        commit_key, done, saved = self._claim(run_id, step_id)
        if done:
            return saved
        try:
            result = fn()
        except Exception as exc:
            self._record_error(commit_key, exc)
            raise
        if inspect.iscoroutine(result):
            result.close()  # it never started, so nothing was sent and the step may be tried again
            self._finish(commit_key, FAILED, "async_fn_rejected", error="fn is async")
            raise TypeError("fn is async; use `await guard.run_once_async(...)`")
        return self._save(commit_key, result)

    async def run_once_async(self, run_id: str, step_id: str, fn: Callable[[], Awaitable[Any]]) -> Any:
        """Same as run_once for an async step body. A cancelled task stays `pending` and is never repeated blindly."""
        commit_key, done, saved = self._claim(run_id, step_id)
        if done:
            return saved
        try:
            result = await fn()
        except Exception as exc:
            self._record_error(commit_key, exc)
            raise
        return self._save(commit_key, result)


def main() -> int:
    ap = argparse.ArgumentParser(description="Check whether any guarded Inngest step is stuck in unknown/pending state.")
    ap.add_argument("command", choices=["status"])
    ap.add_argument("db_path", type=Path)
    args = ap.parse_args()
    if not args.db_path.is_file():
        print(f"no ledger at {args.db_path}")
        return 2
    guard = DurableStepGuard(args.db_path)
    counts = guard.summary()
    print(f"committed {counts[COMMITTED]}, unknown {counts[UNKNOWN]}, pending {counts[PENDING]}, failed {counts[FAILED]}")
    return 1 if (counts[UNKNOWN] > 0 or counts[PENDING] > 0) else 0


if __name__ == "__main__":
    sys.exit(main())
