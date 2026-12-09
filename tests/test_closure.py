"""Dispatch, custody and crash disposition exercised with real locks and offline transport."""

from dataclasses import replace
from io import BytesIO
from pathlib import Path
import json
import os
import subprocess
import sys
import threading
import time
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from phase2_fixture import setup, Feed, Task, Reply, Limits, FOCUS, STEP, DAY, fleet
from crypto_pipeline.parallel import catalog, control, disposition, journal as j
from crypto_pipeline.parallel.engine import run, repair, claim_handle
from crypto_pipeline.access_breaker import read

pytestmark = pytest.mark.skipif(
    os.getenv("ENGINE_LAB_GUARDED") != "1", reason="Offline guard required"
)


@pytest.mark.parametrize(
    "kind,offset", [("fresh", 0), ("recovery", 0), ("fresh", 1), ("recovery", 1)]
)
def test_competing_page_ownership(tmp_path, kind, offset):
    entered, release = threading.Event(), threading.Event()

    def gate(t, a, rows):
        entered.set()
        assert release.wait(3)

    ctx = setup(tmp_path, feed=Feed(gate))
    original = Task("SIM-ATLAS", "oi", (FOCUS, FOCUS + STEP))
    result = {}
    thread = threading.Thread(target=lambda: result.update(run(ctx, "winner", [original])))
    thread.start()
    try:
        assert entered.wait(3)
        other = Task(
            original.symbol,
            original.dataset,
            tuple(x + offset * STEP for x in original.targets),
            kind,
        )
        losing = run(
            ctx, "competitor", [other], kind="recovery" if kind == "recovery" else "collection"
        )
        assert losing["attempts"] == 0 and losing["tasks"] == {"deferred_shared": 1}
    finally:
        release.set()
        thread.join(4)
    assert result["status"] == "complete" and len(ctx.transport.calls) == 1
    with j.connection(ctx.ops) as c:
        assert c.execute("select count(*) from events where kind='admitted'").fetchone()[0] == 1
        assert (
            c.execute("select count(*) from events where kind='transport_started'").fetchone()[0]
            == 1
        )
    with j.connection(ctx.db) as c:
        owners = list(
            map(tuple, c.execute("select raw_file_id,oi_quantity from oi_observations order by 2"))
        )
    assert len(owners) == 2
    repeat = run(
        ctx, "recovery-after-commit", [replace(original, kind="recovery")], kind="recovery"
    )
    assert repeat["attempts"] == 0 and repeat["tasks"] == {"already_present": 1}
    assert run(ctx, "later-collection", [original])["attempts"] == 1
    with j.connection(ctx.db) as c:
        assert (
            list(
                map(
                    tuple,
                    c.execute("select raw_file_id,oi_quantity from oi_observations order by 2"),
                )
            )
            == owners
        )


def fail_write(stage, *_):
    if stage == "before_commit":
        raise OSError("injected rollback")


@pytest.mark.parametrize(
    "stage,expected", [("before_commit", "safely_repairable"), ("before_ack", "readback_required")]
)
def test_dispose_abandoned_local(tmp_path, stage, expected):
    ctx = setup(tmp_path)
    task = Task("SIM-ATLAS", "oi", (FOCUS,))
    run(replace(ctx, hook=fail_write), "fresh", [task])
    aid = ctx.transport.calls[0][0]
    d = run(ctx, "prefer-local", [replace(task, kind="recovery")], kind="recovery")
    assert d["attempts"] == 0 and d["tasks"] == {"deferred_local_review": 1}
    proc = subprocess.run(
        [
            sys.executable,
            str(Path(__file__).resolve().parents[1] / "lab/closure_crash.py"),
            str(tmp_path),
            stage,
            aid,
        ],
        timeout=8,
    )
    assert proc.returncode == 74
    with claim_handle(ctx, "local-owner:interrupted-local"):
        assert disposition.review(ctx, "interrupted-local")["status"] == "owner_busy"
    assert run(ctx, "conflicting", [task])["tasks"] == {"deferred_shared": 1}
    scope = disposition.review(ctx, "interrupted-local")
    assert scope["items"][0]["state"] == expected
    with pytest.raises(ValueError, match="changed"):
        disposition.review(ctx, "interrupted-local", confirm="old")
    assert (
        disposition.review(ctx, "interrupted-local", confirm=scope["digest"])["status"] == "settled"
    )
    assert disposition.review(ctx, "interrupted-local")["status"] == "no_reservation"
    assert len(ctx.transport.calls) == 1
    with j.connection(ctx.db) as c:
        assert c.execute("SELECT count(*) FROM oi_observations").fetchone()[0] == 1
        assert not c.execute("pragma foreign_key_check").fetchall()


def test_uncertain_local_evidence_retains_claim(tmp_path):
    ctx = setup(tmp_path)
    run(replace(ctx, hook=fail_write), "fresh", [Task("SIM-ATLAS", "oi", (FOCUS,))])
    aid = ctx.transport.calls[0][0]
    p = subprocess.run(
        [
            sys.executable,
            str(Path(__file__).resolve().parents[1] / "lab/closure_crash.py"),
            str(tmp_path),
            "before_commit",
            aid,
        ],
        timeout=8,
    )
    assert p.returncode == 74
    (ctx.raw / "v2" / aid / "body.json").write_bytes(b"partial")
    scope = disposition.review(ctx, "interrupted-local")
    assert scope["items"][0]["state"] == "unknown"
    with pytest.raises(ValueError):
        disposition.review(ctx, "interrupted-local", confirm=scope["digest"])
    with j.connection(ctx.ops) as c:
        assert control.counts(c)["repair"] == 1


def test_interrupted_body_peer_and_restoration(tmp_path):
    class BrokenBody(BytesIO):
        def read(self, n):
            if self.tell():
                raise ConnectionResetError("injected partial stream")
            return super().read(2)

    def interrupted(t, a, rows):
        if t.symbol == "SIM-ATLAS":
            return Reply(t.symbol, t.dataset, BrokenBody(b"[{}]"))

    ctx = setup(tmp_path, feed=Feed(interrupted), limits=Limits(attempts=1))
    jobs = [Task(i.symbol, "oi", (FOCUS,)) for i in ctx.instruments]
    assert run(ctx, "incident", jobs)["status"] == "partial"
    with j.connection(ctx.ops) as c:
        assert dict(
            c.execute(
                "SELECT kind,count(*) FROM events WHERE kind IN ('admitted','transport_started','response_headers','capture_ack','write_ack') GROUP BY kind"
            )
        ) == dict(admitted=2, transport_started=2, response_headers=2, capture_ack=1, write_ack=1)
        broken = c.execute("select id from attempts where state='request_failed'").fetchone()[0]
    assert not (ctx.raw / "v2" / broken).exists()
    with j.connection(ctx.db) as c:
        peer = tuple(c.execute("SELECT * FROM oi_observations").fetchone())
    restored = replace(ctx, transport=Feed())
    out = run(restored, "restored", [replace(t, kind="recovery") for t in jobs], kind="recovery")
    assert out["attempts"] == 1 and out["tasks"] == {"already_present": 1, "stored": 1}
    assert repair(restored, "repeat")["refetches"] == 0 and len(restored.transport.calls) == 1
    with j.connection(ctx.db) as c:
        assert (
            tuple(c.execute("SELECT * FROM oi_observations WHERE symbol='SIM-CYGNUS'").fetchone())
            == peer
        )


def test_advancing_four_stream_calendar(tmp_path):
    from workshop import lab

    clock = [DAY + catalog.DAY - STEP]
    ctx = replace(lab(tmp_path, n=2), now=lambda: clock[0], instruments=fleet(2, DAY))
    j.initialize(ctx)
    from crypto_pipeline.access_breaker import save

    save({"version": 1, "suspended": False}, ctx.breaker)
    catalog.initialize(ctx, "moving", DAY, DAY + catalog.DAY)
    midnight = DAY + catalog.DAY
    for n in range(3):
        end = midnight + n * STEP
        clock[0] = end
        catalog.advance(ctx)
        with j.connection(ctx.db) as c:
            assert catalog.lookup(c, (ctx.instruments[0].symbol, "oi", end))["temporal"] == "grace"
        result = run(
            ctx,
            f"cycle-{n}",
            [Task(i.symbol, ds, (end,)) for i in ctx.instruments for ds in ("oi", "klines")],
        )
        assert result["tasks"] == {"stored": 4}
        catalog.publish(ctx, [])
    clock[0] += 600000
    catalog.advance(ctx)
    with catalog.view(ctx) as c:
        assert catalog.meta(c)["asof"] == clock[0]
        for i in ctx.instruments:
            for ds in ("oi", "klines"):
                for n in range(3):
                    r = catalog.lookup(c, (i.symbol, ds, midnight + n * STEP))
                    assert r["sid"] and r["temporal"] == "due"
                assert catalog.lookup(c, (i.symbol, ds, clock[0] + STEP))["temporal"] == "future"
        assert (
            catalog.lookup(c, (ctx.instruments[0].symbol, "klines", clock[0] - STEP))["status"]
            == "missing"
        )
        assert (
            catalog.lookup(c, (ctx.instruments[0].symbol, "oi", clock[0] - STEP))["temporal"]
            == "grace"
        )


def test_cold_metadata_and_one_failed_attempt_per_window(tmp_path):
    from closure_metadata import experiment

    body = (Path(__file__).parent / "fixtures/exchangeInfo.json").read_bytes()
    result = experiment(tmp_path / "cold", body, [("BTCUSDT", "BTC"), ("1000PEPEUSDT", "1000PEPE")])
    assert result["starts"] == 1
    ctx = setup(
        tmp_path / "failure",
        feed=Feed(lambda t, a, r: Reply(t.symbol, t.dataset, BytesIO(b""), 503)),
    )
    page = Task("exchange", "metadata", (), "metadata")
    assert run(ctx, "bad", [page])["attempts"] == 1
    assert run(ctx, "same-window", [page])["tasks"] == {"deferred_shared": 1}
    assert len(ctx.transport.calls) == 1


def test_stop_between_grant_and_handoff(tmp_path):
    from crypto_pipeline.parallel.capture import fetch

    ctx = setup(tmp_path)
    t = Task("SIM-ATLAS", "oi", (FOCUS,))
    j.register(ctx, "scheduled", [t])
    aid, granted = j.admission(ctx, "scheduled", "W1", time.monotonic() + 1)
    j.trip(ctx, "injected-restriction", None, 451)
    fetch(ctx, "scheduled", aid, granted)
    assert len(ctx.transport.calls) == 0
    control.pause(ctx, "operator-pause")
    control.resume(ctx, "operator-pause")
    reopened = setup(tmp_path)
    assert read(reopened.breaker)["suspended"] and run(reopened, "later", [t])["attempts"] == 0
    with j.connection(ctx.ops) as c:
        assert not c.execute("SELECT 1 FROM events WHERE kind='transport_started'").fetchone()
        assert (
            c.execute("SELECT count(*) FROM events WHERE kind='handoff_withheld'").fetchone()[0]
            == 1
        )


def test_early_eof_even_when_received_prefix_is_valid_json(tmp_path):
    def short_response(task, aid, rows):
        body = json.dumps(rows).encode()
        return Reply(
            task.symbol, task.dataset, BytesIO(body), 200, {"Content-Length": str(len(body) + 20)}
        )

    ctx = setup(tmp_path, feed=Feed(short_response), limits=Limits(attempts=1))
    ended = run(ctx, "short-body", [Task("SIM-ATLAS", "oi", (FOCUS,))])
    assert ended["tasks"] == {"failed": 1}
    with j.connection(ctx.db) as c:
        assert not c.execute("SELECT 1 FROM oi_observations").fetchone()
    with j.connection(ctx.ops) as c:
        assert c.execute("SELECT 1 FROM events WHERE kind='response_headers'").fetchone()
        assert not c.execute("SELECT 1 FROM events WHERE kind='capture_ack'").fetchone()
    assert not (ctx.raw / "v2" / ctx.transport.calls[0][0]).exists()
