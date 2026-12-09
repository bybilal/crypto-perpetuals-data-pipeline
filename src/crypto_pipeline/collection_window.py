"""Admit six regular calendar slots after operator clearance. No scheduling or reset here."""
import argparse
import json
import shutil
from pathlib import Path
from time import time_ns

from . import access_breaker, cycle_collector
from .config import PROJECT_ROOT

STEP = 300
SLOTS = 6
BUDGET = 64 * 1024**2
RESERVE = 4 * 1024**3


def admission(first_slot, now, baseline_free, current_free):
    """Only admit starts within the calendar minute; missed slots stay spent."""
    if first_slot <= 0 or first_slot % STEP != 60:
        raise ValueError("First slot must be an established UTC collector minute")
    if baseline_free < RESERVE + BUDGET:
        raise ValueError("Insufficient free space at activation")
    elapsed = now - first_slot
    if not 0 <= elapsed < SLOTS * STEP or elapsed % STEP >= 60:
        return None, "outside_window"
    if current_free < RESERVE or baseline_free - current_free >= BUDGET:
        return None, "disk_budget"
    return first_slot + elapsed // STEP * STEP, "admitted"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--first-slot", type=int, required=True)
    parser.add_argument("--baseline-free", type=int, required=True)
    args = parser.parse_args()
    db = PROJECT_ROOT / "data/db/market_data.sqlite3"
    now_ms = time_ns() // 1_000_000
    slot, reason = admission(args.first_slot, now_ms // 1000, args.baseline_free,
                             shutil.disk_usage(db.parent).free)
    if slot is None:
        print(json.dumps(dict(decision=reason, observed_ms=now_ms)), flush=True)
        return 0
    # Fail closed on missing, corrupt, or suspended state. The normal worker checks again.
    if not access_breaker.STATE_PATH.is_file():
        raise RuntimeError("Breaker evidence unavailable")
    with access_breaker.locked():
        saved = access_breaker.read()
        if not saved["suspended"] and not saved.get("cleared_run_id"):
            raise RuntimeError("Recorded operator clearance required")
    result = cycle_collector.run(db, PROJECT_ROOT/"data/raw", PROJECT_ROOT/"logs",
                                 f"launchd:window-{slot}", trigger="launchd")
    print(json.dumps(result), flush=True)
    return 0 if result.get("duplicate") or result.get("outcome") in {"skipped", "succeeded"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
