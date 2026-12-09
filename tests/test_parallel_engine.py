"""Isolated, real candidate integration tests. The provider boundary is an injected stream."""

from dataclasses import replace
from io import BytesIO
import json
import sqlite3
import threading
import time
from pathlib import Path
import sys
import os
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from phase2_fixture import setup, Feed, Task, Limits, Reply, FOCUS, STEP, values
from crypto_pipeline.parallel import journal as j
from crypto_pipeline.parallel.engine import run, repair
from crypto_pipeline.access_breaker import read

pytestmark = pytest.mark.skipif(
    os.environ.get("ENGINE_LAB_GUARDED") != "1", reason="Use the isolated lab runner"
)


def task(ds="oi", s="SIM-ATLAS", t=FOCUS):
    return Task(s, ds, (t,))


def sql(path, statement, args=()):
    with j.connection(path) as c:
        return [tuple(r) for r in c.execute(statement, args)]


def test_peers_dedup_conflict_precision(tmp_path):
    def override(t, a, rows):
        if t.symbol == "SIM-CYGNUS":
            return Reply(t.symbol, t.dataset, BytesIO(b""), 400)

    ctx = setup(tmp_path, feed=Feed(override))
    out = run(ctx, "peers", [task(), task("klines"), task(s="SIM-CYGNUS")])
    assert out["status"] == "partial"
    owner = sql(ctx.db, "SELECT raw_file_id,oi_quantity FROM oi_observations")[0]
    assert owner[1].endswith(".01234567890123456789")
    assert (
        run(ctx, "peers", [task(), task("klines"), task(s="SIM-CYGNUS")])["status"] == "duplicate"
    )
    assert run(ctx, "duplicate", [task()])["status"] == "complete"
    bad = replace(ctx, transport=Feed(lambda t, a, rows: [dict(rows[0], sumOpenInterest="0.01")]))
    assert run(bad, "conflict", [task()])["status"] == "partial"
    assert sql(ctx.db, "SELECT raw_file_id,oi_quantity FROM oi_observations") == [owner]
    assert (
        "canonical_conflict"
        in sql(ctx.db, "SELECT dispositions FROM v2_capture_commits WHERE operation='conflict'")[0][
            0
        ]
    )
    assert not sql(ctx.db, "PRAGMA foreign_key_check")


@pytest.mark.parametrize(
    "fault,expected",
    [
        ("partial", 1),
        ("empty", 0),
        ("duplicate", 2),
        ("range", 2),
        ("malformed", 0),
        ("binding", 0),
        ("oversize", 0),
        ("offgrid", 1),
        ("unfinished", 0),
    ],
)
def test_http_200_membership(tmp_path, fault, expected):
    def override(t, a, rows):
        if fault == "partial":
            return rows[:1]
        if fault == "empty":
            return []
        if fault == "duplicate":
            return rows + [rows[0]]
        if fault == "range":
            return rows + [values(t.symbol, t.dataset, FOCUS - STEP)]
        if fault == "malformed":
            return Reply(t.symbol, t.dataset, BytesIO(b"{broken"))
        if fault == "binding":
            return Reply("WRONG", t.dataset, BytesIO(b"[]"))
        if fault == "oversize":
            return Reply(t.symbol, t.dataset, BytesIO(b"x" * 300000))
        if fault == "offgrid":
            return [dict(rows[0], timestamp=FOCUS - 3)]
        return rows

    ctx = setup(tmp_path, feed=Feed(override))
    ds = "klines" if fault == "unfinished" else "oi"
    t = FOCUS + 12 * STEP if fault == "unfinished" else FOCUS
    run(ctx, "page", [Task("SIM-ATLAS", ds, (t, t + STEP))])
    table = "oi_observations" if ds == "oi" else "price_candles"
    assert sql(ctx.db, "SELECT COUNT(*) FROM " + table) == [(expected,)]
    if fault == "offgrid":
        assert sql(ctx.db, "SELECT bucket_end_ms FROM oi_observations") == [(None,)]
    if fault == "oversize":
        assert sql(ctx.ops, "SELECT bytes,state FROM attempts") == [
            (ctx.limits.body_bytes, "rejected")
        ]
    assert len(list((ctx.raw / "v2").glob("*/body.json"))) == 1


def test_failed_write_then_offline_repair_twice(tmp_path):
    def fault(stage, t, aid):
        if stage == "before_commit" and t.dataset == "oi":
            raise sqlite3.OperationalError("injected disk transaction rollback")

    ctx = setup(tmp_path, hook=fault)
    run(ctx, "incoming", [task(), task("klines")])
    assert sql(ctx.db, "SELECT count(*) FROM oi_observations") == [(0,)]
    assert sql(ctx.db, "SELECT count(*) FROM price_candles") == [(1,)]
    assert sql(ctx.ops, "SELECT count(*) FROM members WHERE valid=1") == [(2,)]
    aid = sql(ctx.ops, "SELECT id FROM attempts WHERE state='write_failed'")[0][0]
    safe = replace(ctx, hook=lambda *a: None)
    assert repair(safe, "local-1")["outcomes"] == {aid: "stored"}
    owner = sql(ctx.db, "SELECT * FROM oi_observations")
    assert repair(safe, "local-2")["outcomes"] == {} and len(ctx.transport.calls) == 2
    assert sql(ctx.db, "SELECT * FROM oi_observations") == owner
    assert sql(ctx.db, "SELECT commit_ms FROM v2_capture_commits WHERE attempt=?", (aid,)) == [
        (None,)
    ]


def test_stop_inflight_pending_and_retry(tmp_path):
    ready = threading.Event()
    held = threading.Event()
    release = threading.Event()

    def hook(stage, t, aid):
        if stage == "before_write" and t.symbol == "SIM-ATLAS":
            ready.set()
            assert release.wait(3)

    def behavior(t, a, rows):
        if t.symbol == "SIM-CYGNUS":
            raise TimeoutError("retry later")
        if t.symbol == "SIM-ORION":
            held.set()
            assert release.wait(3)
        if t.symbol == "SIM-VEGA":
            assert ready.wait(2) and held.wait(2)
            return Reply(t.symbol, t.dataset, BytesIO(b""), 451)

    ctx = setup(
        tmp_path,
        n=6,
        feed=Feed(behavior),
        hook=hook,
        limits=Limits(retry_ms=100, admission_seconds=4, drain_seconds=2),
    )
    plans = [task(s=i.symbol, t=FOCUS + k * STEP) for k, i in enumerate(ctx.instruments)]
    out = []
    th = threading.Thread(target=lambda: out.append(run(ctx, "race", plans)))
    th.start()
    try:
        until = time.monotonic() + 3
        while time.monotonic() < until and not sql(
            ctx.ops, "SELECT seq FROM events WHERE kind='provider_stop'"
        ):
            time.sleep(0.005)
        assert read(ctx.breaker)["suspended"]
        time.sleep(0.12)
    finally:
        release.set()
        th.join(5)
    assert not th.is_alive()
    assert len(ctx.transport.calls) == 4
    assert sql(
        ctx.ops,
        "SELECT count(*) FROM events WHERE kind='admitted' AND seq>(SELECT seq FROM events WHERE kind='provider_stop')",
    ) == [(0,)]
    assert sql(ctx.db, "SELECT count(*) FROM oi_observations") == [(2,)]
    assert sql(ctx.ops, "SELECT count(*) FROM tasks WHERE state='stopped'") == [(3,)]


@pytest.mark.parametrize(
    "stage",
    [
        "before_finalize",
        "after_finalize",
        "after_handoff",
        "before_commit",
        "after_commit",
        "before_ack",
    ],
)
def test_hard_exit_boundaries(tmp_path, stage):
    import subprocess

    ctx = setup(tmp_path)
    proc = subprocess.run(
        [
            sys.executable,
            str(Path(__file__).resolve().parents[1] / "lab/phase2_crash.py"),
            str(tmp_path),
            stage,
        ],
        timeout=10,
    )
    assert proc.returncode == 77
    assert run(ctx, "crash", [task()])["status"] == "duplicate"
    assert sql(ctx.ops, "SELECT status FROM operations WHERE id='crash'") == [("running",)]
    out = repair(ctx, "repair")
    assert not ctx.transport.calls
    assert sql(ctx.db, "SELECT count(*) FROM oi_observations") == [
        (int(stage != "before_finalize"),)
    ]
    assert sql(ctx.db, "PRAGMA integrity_check") == [("ok",)]
    assert (
        "no_finalized_handoff" in out["outcomes"].values()
        if stage == "before_finalize"
        else out["status"] == "complete"
    )
    assert sql(ctx.ops, "SELECT status FROM operations WHERE id='crash'") == [("running",)]


@pytest.mark.parametrize("fault", ["missing", "corrupt"])
def test_repair_checks_capture(tmp_path, fault):
    def fail(stage, *args):
        if stage == "before_commit":
            raise OSError("rollback")

    ctx = setup(tmp_path, hook=fail)
    run(ctx, "fail", [task()])
    body = next((ctx.raw / "v2").glob("*/body.json"))
    if fault == "missing":
        body.unlink()
    else:
        body.write_bytes(b"changed")
    outcome = repair(ctx, "check")
    assert list(outcome["outcomes"].values()) == ["integrity_failed"]
    assert len(ctx.transport.calls) == 1 and not sql(ctx.db, "SELECT * FROM oi_observations")


def test_slow_writer_and_deadline(tmp_path):
    wait = threading.Event()

    def hook(stage, *_):
        if stage == "before_write":
            wait.wait(2)

    limits = Limits(slots=2, ready_bytes=384 * 1024, admission_seconds=0.12, drain_seconds=0.05)
    ctx = setup(tmp_path, n=10, hook=hook, limits=limits)
    start = time.monotonic()
    try:
        out = run(ctx, "slow", [task(s=i.symbol) for i in ctx.instruments])
        assert out["status"] == "pending_review" and time.monotonic() - start < 1
        assert len(ctx.transport.calls) <= 2
        for (detail,) in sql(ctx.ops, "SELECT detail FROM events WHERE kind='admitted'"):
            assert json.loads(detail)["reserved_bytes"] <= limits.ready_bytes
    finally:
        wait.set()
    until = time.monotonic() + 2
    while time.monotonic() < until and not sql(
        ctx.ops, "SELECT ack FROM attempts WHERE ack IS NOT NULL"
    ):
        time.sleep(0.005)


def test_budget_shared_across_restart(tmp_path):
    limits = Limits(weight=2, oi=2, reserve=0, admission_seconds=0.12, drain_seconds=0.1)
    ctx = setup(tmp_path, limits=limits)
    run(ctx, "first", [task(), task(s="SIM-CYGNUS")])
    restarted = setup(tmp_path, limits=limits)
    assert run(restarted, "second", [task()])["attempts"] == 0
    assert sql(ctx.ops, "SELECT sum(oi) FROM attempts") == [(2,)]
