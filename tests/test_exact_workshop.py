"""Executable laboratory contract, independent checks against stored rows and original receipts."""

import json, os, sys, threading
from dataclasses import replace
from io import BytesIO
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from workshop import lab, seed, FOCUS, STEP, LO, ASOF, EP, Feed, Task
from phase2_fixture import Reply
from crypto_pipeline.parallel import catalog as k, control, plans
from crypto_pipeline.parallel.engine import run, repair

pytestmark = pytest.mark.skipif(
    os.getenv("ENGINE_LAB_GUARDED") != "1", reason="Offline laboratory required"
)


@pytest.fixture
def ctx(tmp_path):
    context = lab(tmp_path)
    seed(context)
    return context


def make(ctx, ids, token="test", **kwargs):
    with k.view(ctx) as c:
        m = k.meta(c)
    return dict(
        token=token,
        instance=m["instance"],
        revision=m["rev"],
        query={"range": "all"},
        ids=[k.identity(m["instance"], *x) for x in ids],
        **kwargs,
    )


def launch(ctx, p):
    return plans.execute(ctx, p["doc"]["id"], p["digest"])


def result(ctx, ids):
    return launch(ctx, plans.prepare(ctx, make(ctx, ids)))["result"]


def test_discover_independent(ctx):
    q = {"range": "all", "statuses": ["write_failed_preserved"]}
    cursor = None
    actual = []
    with k.view(ctx) as c:
        while True:
            page = k.discover(c, q, cursor, 3)
            actual.extend(k.key_for(k.meta(c), x["id"]) for x in page["rows"])
            cursor = page["cursor"]
            if cursor is None:
                break
        assert len(actual) == len(set(actual)) == 14
        from crypto_pipeline.parallel.capture import finalized

        expected = set()
        for a in c.execute(
            "SELECT a.id,a.digest,t.symbol,t.ds FROM tasks t JOIN attempts a ON t.id=a.task WHERE a.state='write_failed'"
        ):
            receipt, _, raw = finalized(ctx, a["id"])
            assert a["digest"] == receipt["sha256"]
            for row in json.loads(raw):
                end = row["timestamp"] if a["ds"] == "oi" else row[6] + 1
                assert not c.execute(
                    f"select 1 from {k.STREAMS[a['ds']]} where symbol=? and bucket_end_ms=?",
                    (a["symbol"], end),
                ).fetchone()
                expected.add((a["symbol"], a["ds"], end))
        assert set(actual) == expected
        by = k.matrix(
            c,
            "SIM-ATLAS",
            k.datetime.fromtimestamp(FOCUS / 1000, k.timezone.utc).date().isoformat(),
            q,
        )
        assert len(by["cells"]) == 576 and sum(r[-1] for r in by["cells"]) == 2
        assert k.lookup(c, ("SIM-VEGA", "oi", ASOF))["status"] == "stored"
        assert k.lookup(c, ("SIM-LYRA", "oi", FOCUS))["status"] == "stored_integrity_failed"
        assert k.lookup(c, ("SIM-HYDRA", "oi", LO))["status"] == "outside"
        assert k.lookup(c, ("SIM-ORION", "oi", ASOF))["status"] == "grace"
        assert k.lookup(c, ("SIM-ORION", "oi", ASOF - 2 * STEP))["status"] == "missing"
        assert k.lookup(c, ("SIM-ORION", "klines", ASOF + STEP))["status"] == "future"
        assert k.lookup(c, ("SIM-VEGA", "klines", FOCUS))["status"] == "stored"
        assert c.execute("PRAGMA query_only").fetchone()[0] == 1
        with pytest.raises(Exception):
            c.execute("delete from target")


def test_freeze_conflict_and_caps(ctx):
    req = make(ctx, [])
    req.update(all=True, query=dict(range="all", statuses=["write_failed_preserved"]))
    p = plans.prepare(ctx, req)
    assert len(p["doc"]["membership"]) == 14 and len(p["doc"]["steps"]) == 7
    assert p == plans.prepare(ctx, req)
    with pytest.raises(k.Conflict):
        plans.prepare(ctx, dict(req, query={"range": "today"}))
    with pytest.raises(ValueError, match="exceed"):
        plans.prepare(ctx, dict(req, token="over", query={"range": "all"}))
    with pytest.raises(k.Conflict):
        plans.execute(ctx, p["doc"]["id"], "changed")
    with k.view(ctx) as c:
        cursor = k.discover(c, {"range": "all"}, limit=3)["cursor"]
    k.publish(ctx)
    with k.view(ctx) as c:
        with pytest.raises(k.Conflict):
            k.discover(c, {"range": "all"}, cursor, 3)
    assert plans.prepare(ctx, req) == p


def test_whole_page_and_source(ctx):
    key = ("SIM-ATLAS", "oi", FOCUS)
    p = plans.prepare(ctx, make(ctx, [key]))
    members = p["doc"]["membership"]
    assert [r["selected"] for r in members] == [True, False] and p["doc"]["requests_reserved"] == 0
    calls = len(ctx.transport.calls)
    r = launch(ctx, p)
    assert launch(ctx, p) == r
    assert (
        r["result"]["counts"] == {"repaired": 2}
        and len(ctx.transport.calls) == calls
        and r["result"]["http_attempts"] == 0
    )
    with k.view(ctx) as c:
        for member in members:
            d = k.period(c, member["id"])
            assert d["status"] == "stored_repaired" and d["owner"]["id"] == member["before"][2]
            assert d["owner"]["values"]["oi_quantity"].endswith("01234567890123456789")
            assert (
                d["receipt"]["op"] == "overlap-at-pause"
                and d["receipt"]["indexed_by"] != d["receipt"]["op"]
            )
        assert (
            not c.execute("pragma foreign_key_check").fetchall()
            and c.execute("pragma integrity_check").fetchone()[0] == "ok"
        )


def test_revalidate_and_expiry(ctx, monkeypatch):
    row = ("SIM-ORION", "klines", FOCUS - 8 * STEP)
    p = plans.prepare(ctx, make(ctx, [row]))
    run(ctx, "other", [Task(row[0], row[1], (row[2],))])
    assert launch(ctx, p)["result"]["counts"] == {"already_present": 1}
    q = plans.prepare(ctx, make(ctx, [("SIM-ORION", "oi", FOCUS - 7 * STEP)], "exp"))
    monkeypatch.setattr(plans, "utc_ms", lambda: q["doc"]["expires"] + 1)
    with pytest.raises(k.Conflict, match="expired"):
        launch(ctx, q)


def test_overlap_and_restart(ctx):
    ids = [("SIM-ORION", "oi", FOCUS - 7 * STEP), ("SIM-ORION", "oi", FOCUS - 6 * STEP)]
    p = plans.prepare(ctx, make(ctx, ids))
    p2 = plans.prepare(ctx, make(ctx, ids, "next"))
    entered = threading.Event()
    release = threading.Event()
    done = []

    def stop(stage, *args):
        if stage == "transport_handoff":
            entered.set()
            release.wait(3)
        if stage == "after_wave_dispatch":
            raise InterruptedError()

    def first():
        with pytest.raises(InterruptedError):
            launch(replace(ctx, hook=stop), p)
        done.append(True)

    t = threading.Thread(target=first)
    t.start()
    try:
        assert entered.wait(3)
        with pytest.raises(k.Conflict):
            launch(ctx, p2)
        conflict = run(ctx, "overlapping-fresh", [Task(ids[0][0], "oi", (ids[0][2],))])
        assert conflict["tasks"] == {"deferred_shared": 1} and conflict["attempts"] == 0
    finally:
        release.set()
        t.join(5)
    assert done and not t.is_alive()
    calls = len(ctx.transport.calls)
    finished = launch(lab(ctx.root), p)
    assert finished["result"]["counts"] == {"recovered": 1, "omitted": 1}
    assert finished["result"]["http_attempts"] == 1 and len(ctx.transport.calls) == calls
    assert launch(ctx, p) == finished


def test_ack_readback_under_provider_stop(ctx):
    feed = Feed(lambda t, a, r: Reply(t.symbol, t.dataset, BytesIO(b""), 451))
    run(replace(ctx, transport=feed), "stop-now", [Task("SIM-ORION", "oi", (FOCUS - 5 * STEP,))])
    k.publish(ctx)
    calls = len(feed.calls)
    r = result(ctx, [("SIM-NOVA", "oi", FOCUS)])
    assert r["counts"] == {"readback": 1} and r["http_attempts"] == 0
    r = launch(ctx, plans.prepare(ctx, make(ctx, [("SIM-ATLAS", "oi", FOCUS)], "local")))
    assert r["result"]["counts"] == {"repaired": 2}
    control.pause(ctx, "operator", "test", 10)
    control.resume(ctx, "operator")
    assert (
        run(lab(ctx.root), "after-restart", [Task("SIM-ORION", "oi", (FOCUS,))])["attempts"] == 0
        and len(feed.calls) == calls
    )


def test_local_binding_and_pause(ctx):
    q = plans.prepare(ctx, make(ctx, [("SIM-ATLAS", "oi", FOCUS)]))
    control.pause(ctx, "maintenance", "review", 50)
    with pytest.raises(k.Conflict):
        launch(ctx, q)
    assert repair(ctx, "local", limit=1)["status"] == "deferred"
    control.resume(ctx, "maintenance")
    aid = q["doc"]["steps"][0]["attempt"]
    repair(ctx, "local", limit=1, attempt=aid, binding="A")
    with pytest.raises(ValueError, match="Conflicting"):
        repair(ctx, "local", limit=1, attempt=aid, binding="B")
    with k.view(ctx) as c:
        ep = c.execute("SELECT * FROM episodes WHERE id=?", (EP,)).fetchone()
        assert (
            ep["requested"] <= ep["effective"] <= ep["drained"] <= ep["resume"]
            and ep["first_fresh"] == "fresh-after-resume"
        )


@pytest.mark.parametrize(
    "code,hint,number,expected,minimum",
    [
        (503, "2", 1, "retry", 2000),
        (503, "120", 1, "deferred_guidance", 120000),
        (503, None, 2, "exhausted", 30),
        (429, "2", 1, "stopped", 2000),
        (400, None, 1, "terminal", 15),
        (None, "Thu, 01 Jan 1970 00:00:02 GMT", 1, "retry", 2000),
    ],
)
def test_retry_structured(code, hint, number, expected, minimum):
    v = control.retry_policy(code, TimeoutError(), number, 2, 15, "stable", hint, 0)
    assert v["disposition"] == expected and v["delay_ms"] >= minimum and v["budget"] == 2


def test_changed_bytes_and_explicit_identity(ctx):
    key = ("SIM-ATLAS", "oi", FOCUS)
    p = plans.prepare(ctx, make(ctx, [key]))
    aid = p["doc"]["steps"][0]["attempt"]
    raw = ctx.raw / "v2" / aid / "body.json"
    data = raw.read_bytes()
    raw.write_bytes(data.replace(b"87012", b"98123", 1))
    r = launch(ctx, p)
    assert (
        all(x.startswith("deferred") for x in r["result"]["counts"])
        and r["result"]["http_attempts"] == 0
    )
    req = make(ctx, [key], "mismatch")
    req["ids"][0][0] = "another-instance"
    with pytest.raises(ValueError):
        plans.prepare(ctx, req)
