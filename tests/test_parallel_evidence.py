from pathlib import Path
from dataclasses import replace
from io import BytesIO
import json, os, sqlite3, sys, time
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from phase2_fixture import setup, Feed, Task, Reply, FOCUS, DAY, Limits
from crypto_pipeline.parallel.evidence import policy, classify, frame, start_review, seal
from crypto_pipeline.parallel.engine import run, repair
from crypto_pipeline.parallel import journal as j

pytestmark = pytest.mark.skipif(
    os.environ.get("ENGINE_LAB_GUARDED") != "1", reason="Requires guarded lab"
)


def test_readiness_precedence():
    a = dict(state="write_failed", valid=True, usable=True)
    assert classify(False, "due", {}, [a]) == "write_failed_preserved"
    for key in ("valid", "usable"):
        assert classify(False, "due", {}, [dict(a, **{key: False})]) != "write_failed_preserved"
    assert classify(None, "due", {}, [dict(a, state="commit_unconfirmed")]) == "commit_unconfirmed"
    assert classify(True, "due", dict(ack=True, rehash=True, match=True), [a]) == "stored"
    assert (
        classify(True, "due", dict(ack=True, rehash=False, match=None), [a])
        == "stored_integrity_failed"
    )
    assert classify(False, "due", {}, [dict(a, state="captured")]) == "awaiting_write"
    assert not policy(True, True, None, True, True, True)["ready"]
    assert not policy(True, True, True, False, True, True)["ready"]
    assert policy(True, True, True, True, True, True)["ready"]


@pytest.mark.parametrize("stage", ["before_finalize", "after_finalize", "after_handoff"])
def test_evidence_storage_failure(tmp_path, stage):
    def fail(s, t, aid):
        if s == stage:
            raise OSError(28, "simulated evidence storage full")

    ctx = setup(tmp_path, hook=fail, limits=Limits(workers=1, slots=1, ready_bytes=192 * 1024))
    tasks = [Task(i.symbol, "oi", (FOCUS,)) for i in ctx.instruments]
    result = run(ctx, "evidence-failure", tasks)
    assert len(ctx.transport.calls) == 1 and (ctx.ops.parent / "evidence-stop").is_file()
    assert result["status"] == "pending_review"
    safe = replace(ctx, hook=lambda *a: None)
    checked = repair(safe, "repair")
    assert list(checked["outcomes"].values()) == [
        "no_finalized_handoff" if stage == "before_finalize" else "stored"
    ]
    assert len(ctx.transport.calls) == 1


def test_actual_sqlite_contention_and_readback(tmp_path):
    ctx = setup(tmp_path)
    with j.connection(ctx.db, write=True) as blocker:
        result = run(ctx, "locked", [Task("SIM-ATLAS", "oi", (FOCUS,))])
    assert result["status"] == "pending_review"
    out = repair(ctx, "repair")
    assert list(out["outcomes"].values()) == ["stored"] and len(ctx.transport.calls) == 1
    with j.connection(ctx.db) as c:
        assert c.execute("SELECT count(*) FROM oi_observations").fetchone()[0] == 1


def test_slow_read_and_schema_repeat(tmp_path):
    class Slow(BytesIO):
        def read(self, n):
            time.sleep(0.04)
            return super().read(n)

    feed = Feed(lambda t, a, rows: Reply(t.symbol, t.dataset, Slow(b"[]")))
    limits = Limits(io_seconds=0.015, attempts=1)
    ctx = setup(tmp_path, feed=feed, limits=limits)
    out = run(ctx, "slow-read", [Task("SIM-ATLAS", "oi", (FOCUS,))])
    assert out["status"] == "partial" and out["attempts"] == 1
    j.initialize(ctx)
    with j.connection(ctx.db) as c:
        assert c.execute("PRAGMA user_version").fetchone()[0] == 4
        assert c.execute("SELECT version FROM collection_schema_version").fetchone()[0] == 2
        c.execute("BEGIN")
        c.execute("DROP TABLE v2_capture_commits")
        c.rollback()
        assert not c.execute("PRAGMA foreign_key_check").fetchall()
        assert c.execute("SELECT count(*) FROM v2_capture_commits").fetchone()[0] == 0


def test_real_metadata_cache_with_explicit_context(tmp_path):
    from crypto_pipeline.parallel.model import Instrument

    specs = json.loads((Path(__file__).parent / "fixtures/exchangeInfo.json").read_text())
    inst = tuple(
        Instrument(s["symbol"], s["baseAsset"], s["quoteAsset"], DAY) for s in specs["symbols"]
    )
    feed = Feed(lambda t, a, rows: specs)
    ctx = setup(tmp_path, instruments=inst, feed=feed)
    task = Task("exchange", "metadata", (), "metadata")
    assert run(ctx, "refresh", [task])["status"] == "complete"
    assert run(ctx, "cached", [task])["tasks"] == {"cache_hit": 1}
    assert len(feed.calls) == 1
    with j.connection(ctx.db) as c:
        assert c.execute("SELECT count(*) FROM metadata_sources").fetchone()[0] == 1
        assert (
            c.execute(
                "SELECT underlying_multiplier FROM contracts WHERE symbol='1000PEPEUSDT'"
            ).fetchone()[0]
            is None
        )


def test_snapshot_evidence_and_historical_identity(tmp_path):
    ctx = setup(tmp_path / "state")
    task = Task("SIM-ATLAS", "oi", (FOCUS,))

    def fault(s, t, a):
        if s == "before_write":
            raise OSError("fixture")

    run(replace(ctx, hook=fault), "held", [task])
    path = tmp_path / "f.sqlite3"
    start_review(ctx, path, DAY, "test")
    frame(ctx, path, "one", "before", "held")
    repair(ctx, "local")
    frame(ctx, path, "two", "after", "local")
    frame(ctx, path, "unreadable", "core unavailable", "local", core_access=False)
    seal(path)
    with sqlite3.connect(path) as c:
        rows = list(
            c.execute(
                "SELECT status,present,ready,evidence FROM periods WHERE symbol='SIM-ATLAS' AND ds='oi' AND end=? ORDER BY rowid",
                (FOCUS,),
            )
        )
        assert [tuple(r[:3]) for r in rows] == [
            ("write_failed_preserved", 0, 0),
            ("stored_repaired", 1, 1),
            ("unknown", None, 0),
        ]
        assert json.loads(rows[1][3])["owner"]["values"]["oi_quantity"].endswith(
            "01234567890123456789"
        )
        assert json.loads(rows[1][3])["owner"]["source_id"] is not None
