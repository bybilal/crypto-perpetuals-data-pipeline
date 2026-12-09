import os, sys, time, threading
from dataclasses import replace
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from workshop import lab, bootstrap, FOCUS, STEP
from phase2_fixture import Task
from crypto_pipeline.parallel import catalog as k, journal as j, plans, control
from crypto_pipeline.parallel.engine import run

pytestmark = pytest.mark.skipif(
    os.getenv("ENGINE_LAB_GUARDED") != "1", reason="Offline laboratory required"
)


def test_sparse_page_cap_aggregate_queue_and_storage(tmp_path, monkeypatch):
    ctx = lab(tmp_path, 2)
    bootstrap(ctx)
    m = k.publish(ctx)
    ids = [k.identity(m["instance"], "SIM-ATLAS", "oi", FOCUS - i * 2 * STEP) for i in range(5)]
    r = dict(instance=m["instance"], revision=m["rev"], token="sparse", ids=ids, query={})
    with pytest.raises(ValueError, match="budget"):
        plans.prepare(ctx, r)
    r["ids"] = ids[:2]
    p = plans.prepare(ctx, r)
    assert p["doc"]["requests_reserved"] == 4
    monkeypatch.setattr(plans, "disk_ok", lambda c: False)
    with pytest.raises(k.Conflict):
        plans.execute(ctx, p["doc"]["id"], p["digest"])
    c = replace(ctx, limits=replace(ctx.limits, max_tasks=1))
    t = Task("SIM-ATLAS", "oi", (FOCUS,))
    j.register(c, "held", [t])
    with pytest.raises(ValueError, match="Aggregate"):
        j.register(c, "second", [t])
    assert len(ctx.transport.calls) == 0


def test_admission_owner_deadline_and_deferred_budget(tmp_path):
    ctx = lab(tmp_path, 2)
    bootstrap(ctx)
    c = replace(
        ctx, limits=replace(ctx.limits, weight=2, oi=2, reserve=1), quota_clock=lambda: 100000
    )
    t = Task("SIM-ATLAS", "oi", (FOCUS,), "recovery")
    fresh = Task("SIM-CYGNUS", "oi", (FOCUS,))
    j.register(c, "a", [t], "recovery")
    j.register(c, "b", [fresh])
    assert j.admission(c, "a", "W1", time.monotonic() + 1) is None
    assert j.admission(c, "b", "W1", time.monotonic() - 1) is None
    aid, task = j.admission(c, "b", "W1", time.monotonic() + 1)
    assert task == fresh
    assert j.admission(c, "a", "W2", time.monotonic() + 1) is None
    with j.connection(ctx.db) as conn:
        assert (
            conn.execute(
                "select op from attempts a join tasks t ON t.id=a.task where a.id=?", (aid,)
            ).fetchone()[0]
            == "b"
        )
        assert conn.execute("select state from tasks where op='a'").fetchone()[0] == "queued"


def test_drain_worker_and_paused_repair_race(tmp_path):
    ctx = lab(tmp_path, 2)
    bootstrap(ctx)
    entered = threading.Event()
    go = threading.Event()

    def block(stage, *args):
        if stage == "before_write":
            entered.set()
            go.wait(2)

    t = threading.Thread(
        target=run, args=(replace(ctx, hook=block), "active", [Task("SIM-ATLAS", "oi", (FOCUS,))])
    )
    t.start()
    try:
        assert entered.wait(3)
        report = control.pause(ctx, "episode", "drain", 10)
        assert report["remaining"]["network"] == 0 and report["remaining"]["writer"] == 1
        assert (
            not report["drained"]
            and run(ctx, "during", [Task("SIM-CYGNUS", "oi", (FOCUS,))])["attempts"] == 0
        )
    finally:
        go.set()
        t.join(3)
    assert control.pause(ctx, "episode", "drain", 200)["drained"]
