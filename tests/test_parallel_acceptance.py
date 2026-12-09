"""Capability and migration checks using an explicitly supplied, isolated copy."""

from contextlib import closing
from io import BytesIO
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from phase2_fixture import setup, Feed, Reply, Task, FOCUS, Limits
from crypto_pipeline.parallel import journal as j
from crypto_pipeline.parallel.engine import run

pytestmark = pytest.mark.skipif(
    os.environ.get("ENGINE_LAB_GUARDED") != "1", reason="Guarded temporary laboratory required"
)


def test_external_weight_survives_restart_and_expires(tmp_path):
    tick = [120000]

    def headers(t, aid, rows):
        return Reply(
            t.symbol,
            t.dataset,
            BytesIO(json.dumps(rows).encode()),
            headers={"X-MBX-USED-WEIGHT-1M": "4"},
        )

    limits = Limits(workers=1, slots=2, weight=5, oi=10, reserve=0, admission_seconds=0.14)
    ctx = setup(tmp_path, feed=Feed(headers), limits=limits, clock=lambda: tick[0])
    t = Task("SIM-ATLAS", "klines", (FOCUS,))
    assert run(ctx, "first", [t])["attempts"] == 1
    restored = setup(tmp_path, limits=limits, clock=lambda: tick[0])
    assert run(restored, "conservative", [t])["attempts"] == 0
    tick[0] += 60001
    assert run(restored, "expired", [t])["attempts"] == 1


def test_external_stop_when_marker_cannot_be_saved(tmp_path, monkeypatch):
    def access(t, a, r):
        return Reply(t.symbol, t.dataset, BytesIO(b""), 451)

    ctx = setup(tmp_path, feed=Feed(access), limits=Limits(workers=1))

    def no_marker(*args):
        raise OSError("fixture cannot save marker")

    monkeypatch.setattr(j, "alarm", no_marker)
    result = run(ctx, "restriction", [Task(i.symbol, "oi", (FOCUS,)) for i in ctx.instruments])
    assert result["attempts"] == 1 and ctx.stop_signal.is_set()
    with j.connection(ctx.ops) as c:
        assert c.execute("SELECT stop FROM config").fetchone()[0] == "HTTP 451"
    restarted = setup(tmp_path, limits=ctx.limits)
    assert run(restarted, "restart", [Task("SIM-ATLAS", "oi", (FOCUS,))])["attempts"] == 0


def test_populated_extension_preserves_original_rows(tmp_path, monkeypatch):
    from crypto_pipeline.cycle_migration import migrate
    from crypto_pipeline.storage import loader, migrations

    source = tmp_path / "populated-legacy.sqlite3"
    raw = tmp_path / "legacy" / "raw"
    raw.mkdir(parents=True)
    capture = raw / "BTCUSDT_oi_20300101T000000Z.json"
    capture.write_bytes((Path(__file__).parent / "fixtures/BTCUSDT_oi.json").read_bytes())
    monkeypatch.setattr(loader, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(loader, "RAW_DIR", raw)
    with closing(sqlite3.connect(source)) as prior:
        migrations.apply_migrations(prior)
        migrate(prior)
        with prior:
            assert loader.load_files(prior, [capture])["oi_inserted"] > 0
    db = tmp_path / "data/db/market_data.sqlite3"
    db.parent.mkdir(parents=True)
    with (
        closing(sqlite3.connect(Path(source).as_uri() + "?mode=ro", uri=True)) as src,
        closing(sqlite3.connect(db)) as dst,
    ):
        src.backup(dst)

    def fingerprint(c, t, row_hi):
        digest = hashlib.sha256()
        count = 0
        for row in c.execute(f'SELECT * FROM "{t}" WHERE rowid<=? ORDER BY rowid', (row_hi,)):
            digest.update(json.dumps(row, separators=(",", ":"), ensure_ascii=True).encode())
            digest.update(b"\n")
            count += 1
        return count, digest.hexdigest()

    with closing(sqlite3.connect(db)) as c:
        names = [
            r[0]
            for r in c.execute(
                "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )
        ]
        assert "v2_capture_commits" not in names
        limits = {t: (c.execute(f'SELECT max(rowid) FROM "{t}"').fetchone()[0] or 0) for t in names}
        before = {t: fingerprint(c, t, v) for t, v in limits.items()}
        schema = list(
            c.execute("SELECT name,sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY name")
        )
    ctx = setup(tmp_path)
    j.initialize(ctx)
    assert (
        run(ctx, "isolated-populated-acceptance", [Task("SIM-ATLAS", "oi", (FOCUS,))])["status"]
        == "complete"
    )
    with closing(sqlite3.connect(db)) as c:
        assert {t: fingerprint(c, t, v) for t, v in limits.items()} == before
        assert (
            list(
                c.execute(
                    "SELECT name,sql FROM sqlite_schema WHERE sql IS NOT NULL AND name!='v2_capture_commits' ORDER BY name"
                )
            )
            == schema
        )
        assert c.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert not c.execute("PRAGMA foreign_key_check").fetchall()
        assert (
            c.execute(
                "SELECT count(*) FROM collection_responses WHERE outcome='response_saved' AND symbol='SIM-ATLAS'"
            ).fetchone()[0]
            == 1
        )
        c.execute("BEGIN")
        c.execute("DROP TABLE v2_capture_commits")
        assert (
            list(
                c.execute("SELECT name,sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY name")
            )
            == schema
        )
        c.rollback()
        assert c.execute("SELECT count(*) FROM v2_capture_commits").fetchone()[0] == 1


def test_receipt_creation_failure_leaves_unacknowledged_bytes(tmp_path, monkeypatch):
    from crypto_pipeline.parallel.engine import repair

    opened = Path.open

    def fault(path, mode="r", *args, **kwargs):
        if path.name == "receipt.json" and mode == "x":
            raise OSError(28, "receipt medium full")
        return opened(path, mode, *args, **kwargs)

    ctx = setup(tmp_path, limits=Limits(workers=1))
    monkeypatch.setattr(Path, "open", fault)
    result = run(ctx, "receipt-full", [Task(i.symbol, "oi", (FOCUS,)) for i in ctx.instruments])
    assert result["attempts"] == 1 and result["status"] == "pending_review"
    assert len(list((ctx.raw / "v2").glob(".*/body.json"))) == 1
    assert list(repair(ctx, "examine")["outcomes"].values()) == ["no_finalized_handoff"]
    assert len(ctx.transport.calls) == 1


@pytest.mark.parametrize("change", ["absent", "changed"])
def test_uncertain_marker_requires_canonical_value_readback(tmp_path, change):
    from dataclasses import replace
    from crypto_pipeline.parallel.engine import repair

    def lost(stage, *args):
        if stage == "after_commit":
            raise OSError("lost acknowledgement")

    ctx = setup(tmp_path, hook=lost)
    run(ctx, "uncertain", [Task("SIM-ATLAS", "oi", (FOCUS,))])
    with j.connection(ctx.db, write=True) as c:
        if change == "absent":
            c.execute("DELETE FROM oi_observations")
        else:
            c.execute("UPDATE oi_observations SET oi_quantity='999'")
    result = repair(replace(ctx, hook=lambda *args: None), "check")
    assert list(result["outcomes"].values()) == ["integrity_failed"]
    assert len(ctx.transport.calls) == 1
    with j.connection(ctx.db) as c:
        actual = c.execute("SELECT oi_quantity FROM oi_observations").fetchall()
        assert [r[0] for r in actual] == ([] if change == "absent" else ["999"])


def test_gap_times_use_observed_clock_and_repair_uses_recorded_start(tmp_path):
    from dataclasses import replace
    from crypto_pipeline.parallel.engine import repair
    from crypto_pipeline.parallel.model import utc_ms

    floor = utc_ms()
    ctx = setup(tmp_path, feed=Feed(lambda t, a, r: []))
    task = Task("SIM-ATLAS", "oi", (FOCUS,))
    run(ctx, "empty", [task])

    def fail(stage, *a):
        if stage == "before_commit":
            raise OSError("rollback")

    run(replace(ctx, transport=Feed(), hook=fail), "incoming", [task])
    repair(ctx, "offline-check")
    with j.connection(ctx.ops) as side, j.connection(ctx.db) as c:
        saved = side.execute("SELECT started FROM operations WHERE id='offline-check'").fetchone()[
            0
        ]
        assert (
            c.execute(
                "SELECT started_ms FROM pipeline_runs WHERE run_id='offline-check'"
            ).fetchone()[0]
            == saved
        )
        times = c.execute(
            "SELECT detected_ms,recovered_ms FROM observation_gaps WHERE symbol='SIM-ATLAS'"
        ).fetchone()
        assert floor <= times[0] <= times[1] <= utc_ms()
