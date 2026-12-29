"""Break replay_guard.py one line at a time and check whether test_replay_guard.py catches every break."""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SRC = Path(__file__).parent
TARGET = "replay_guard.py"

MUTANTS = {
    "blank event name accepted": ('if not name or not str(name).strip():\n        raise ValueError("event name must be non-empty")', 'if False:\n        raise ValueError("event name must be non-empty")'),
    "non-dict data with id_fields accepted": ('if not isinstance(data, dict):\n            raise ValueError("event data must be a dict when id_fields is specified")', 'if False:\n            raise ValueError("event data must be a dict when id_fields is specified")'),
    "missing id_fields accepted": ('if not subset:\n            raise ValueError(f"none of id_fields {id_fields!r} found in event data")', 'if False:\n            raise ValueError(f"none of id_fields {id_fields!r} found in event data")'),
    "event hash not sorted": ('raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str).encode("utf-8")', 'raw = json.dumps(payload, sort_keys=False, separators=(",", ":"), ensure_ascii=False, default=str).encode("utf-8")'),
    "existing event id overwritten": ('if existing and str(existing).strip():\n            stamped.append(str(existing))\n            continue', 'if False:\n            stamped.append(str(existing))\n            continue'),
    "require_event_id ignored": ('if require_event_id:\n            raise MissingEventIDError', 'if False:\n            raise MissingEventIDError'),
    "event id not written onto object": ('setattr(ev, "id", eid)', 'pass'),
    "invalid mode accepted": ('if mode not in ("strict", "warn"):\n        raise ValueError("mode must be \'strict\' or \'warn\'")', 'if False:\n        raise ValueError("mode must be \'strict\' or \'warn\'")'),
    "duplicate step count threshold wrong": ('if count > 1:', 'if count > 2:'),
    "strict mode never raises": ('if mode == "strict":\n                raise DuplicateStepIDError(', 'if False:\n                raise DuplicateStepIDError('),
    "diagnostics not recorded": ('diagnostics.append(diag)', 'pass'),
    "before_send_events ignores require_event_id": ('if require_event_id:\n                stamp_events(events, require_event_id=True, id_fields=id_fields)', 'if False:\n                stamp_events(events, require_event_id=True, id_fields=id_fields)'),
    "before_send_events ignores auto_event_id": ('elif auto_event_id:\n                stamp_events(events, require_event_id=False, id_fields=id_fields)', 'elif False:\n                stamp_events(events, require_event_id=False, id_fields=id_fields)'),
    "blank run_id accepted": ('if not run_id or not run_id.strip():\n            raise ValueError("run_id must be non-empty")', 'if False:\n            raise ValueError("run_id must be non-empty")'),
    "blank step_id accepted": ('if not step_id or not step_id.strip():\n            raise ValueError("step_id must be non-empty")', 'if False:\n            raise ValueError("step_id must be non-empty")'),
    "committed step re-executes instead of caching": ('elif row["status"] == COMMITTED:', 'elif False:'),
    "failed 4xx never retried": ('elif row["status"] == FAILED:', 'elif False:'),
    "unknown step allowed to execute blindly": ('raise UnknownStepOutcomeError(\n                    f"Step {commit_key!r} is in {row[\'status\']!r} state; refusing blind duplicate side effect."\n                )', 'pass'),
    "4xx treated as unknown": ('return _status_code(exc) in DETERMINISTIC_CLIENT_ERRORS', 'return False'),
    "500 treated as deterministic 4xx": ('DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 409, 422})', 'DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 409, 422, 500})'),
    "429 treated as deterministic 4xx": ('DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 409, 422})', 'DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 409, 422, 429})'),
    "408 treated as deterministic 4xx": ('DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 409, 422})', 'DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 409, 422, 408})'),
    "unknown failure persisted as failed": ('(UNKNOWN, err_text, time.time(), commit_key),\n                )\n                self._log(conn, commit_key, "unknown_outcome", err_text)', '(FAILED, err_text, time.time(), commit_key),\n                )\n                self._log(conn, commit_key, "unknown_outcome", err_text)'),
    "committed result not saved": ('(COMMITTED, encoded, time.time(), commit_key),', '(COMMITTED, None, time.time(), commit_key),'),
    "status cli ignores missing db": ('if not args.db_path.is_file():\n        print(f"no ledger at {args.db_path}")\n        return 2', 'if False:\n        print(f"no ledger at {args.db_path}")\n        return 2'),
    "status cli never alarms on unknown": ('return 1 if (counts[UNKNOWN] > 0 or counts[PENDING] > 0) else 0', 'return 0'),
}


def run_one(item: tuple[str, tuple[str, str] | None]) -> tuple[str, int, str]:
    name, change = item
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        work = Path(tmp) / "repo"
        shutil.copytree(SRC, work, ignore=shutil.ignore_patterns("__pycache__", ".github", ".pytest_cache", ".git"))
        if change is not None:
            old, new = change
            text = (work / TARGET).read_text(encoding="utf-8")
            assert text.count(old) == 1, f"{name}: expected 1 match, got {text.count(old)}"
            (work / TARGET).write_text(text.replace(old, new), encoding="utf-8")
        done = subprocess.run(
            [sys.executable, "-B", "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider", "test_replay_guard.py"],
            cwd=work,
            capture_output=True,
            text=True,
            timeout=60,
        )
        lines = done.stdout.strip().splitlines() or [done.stderr.strip()[-200:]]
        return name, done.returncode, lines[-1]


if __name__ == "__main__":
    missed = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        for name, code, last in pool.map(run_one, [("ORIGINAL", None), *MUTANTS.items()]):
            ok = (code == 0) == (name == "ORIGINAL")
            if not ok:
                missed.append(name)
            print(f"{'ok    ' if ok else 'MISSED'} {name}: {last}")
    print(f"{len(MUTANTS)} breaks, {len(missed)} missed")
    sys.exit(1 if missed else 0)
