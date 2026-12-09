"""Invented input only. Used by regression cases, workloads and evidence recording."""

from io import BytesIO
import json
import threading
import time
from crypto_pipeline.parallel.model import Instrument, Context, Limits, Reply, STEP, Task as Task
from crypto_pipeline.parallel import journal
from crypto_pipeline.access_breaker import save

DAY = 1795392000000  # 2026-11-23 00:00 UTC
FOCUS = DAY + 12 * 3600000
NAMES = (
    "SIM-ATLAS",
    "SIM-CYGNUS",
    "SIM-ORION",
    "SIM-VEGA",
    "SIM-LYRA",
    "SIM-NOVA",
    "SIM-DRACO",
    "SIM-PAVO",
    "SIM-ARA",
    "SIM-HYDRA",
)


def fleet(n, start=DAY):
    return tuple(
        Instrument(
            NAMES[i] if i < len(NAMES) else f"SIM-{i + 1:03}", f"UNIT-{i + 1:03}", "USDT", start
        )
        for i in range(n)
    )


def values(symbol, ds, t):
    if ds == "oi":
        return dict(
            symbol=symbol,
            timestamp=t,
            sumOpenInterest=f"{200 + t // STEP % 97}.01234567890123456789",
            sumOpenInterestValue="87012.000000000000000183",
            CMCCirculatingSupply=None,
        )
    return [
        t - STEP,
        "45.000000000000000011",
        "46.002",
        "44.001",
        "45.000000000000000019",
        "8.003000000000000002",
        t - 1,
        "360.22",
        17,
        "2.0001",
        "90.03",
        "0",
    ]


class Feed:
    def __init__(self, override=None, delay=0):
        self.override = override
        self.delay = delay
        self.calls = []
        self.lock = threading.Lock()

    def __call__(self, t, deadline, aid):
        with self.lock:
            self.calls.append((aid, t))
        if self.delay:
            time.sleep(self.delay)
        rows = [values(t.symbol, t.dataset, k) for k in t.targets]
        if self.override:
            result = self.override(t, aid, rows)
            if isinstance(result, Reply):
                return result
            if result is not None:
                rows = result
        return Reply(t.symbol, t.dataset, BytesIO(json.dumps(rows, separators=(",", ":")).encode()))


def setup(root, n=2, feed=None, limits=None, hook=None, clock=None, start=DAY, instruments=None):
    ctx = Context(
        root,
        instruments or fleet(n, start),
        feed or Feed(),
        limits or Limits(retry_ms=4, admission_seconds=6, drain_seconds=2),
        now=lambda: FOCUS + 30 * 60000,
        quota_clock=clock or journal.utc_ms,
        hook=hook or (lambda *a: None),
    )
    journal.initialize(ctx)
    if not ctx.breaker.exists():
        save(dict(version=1, suspended=False, cleared_run_id="synthetic-lab"), ctx.breaker)
    return ctx
