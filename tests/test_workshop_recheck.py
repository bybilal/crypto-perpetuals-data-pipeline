from pathlib import Path
import os, sys
from dataclasses import replace
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from workshop import lab, FOCUS, DAY, STEP, ASOF, bootstrap, seed
from crypto_pipeline.parallel import catalog as k, plans, journal as j
from crypto_pipeline.parallel.engine import run
from crypto_pipeline.parallel.model import Task
from phase2_fixture import fleet

pytestmark = pytest.mark.skipif(
    os.getenv("ENGINE_LAB_GUARDED") != "1", reason="Isolated worker only"
)


def test_retention_boundary_without_any_receipt(tmp_path):
    ctx = replace(lab(tmp_path, 2), instruments=fleet(2, DAY - 32 * k.DAY))
    j.initialize(ctx)
    k.initialize(ctx, "older", DAY - 31 * k.DAY, DAY)
    k.publish(ctx)
    with k.view(ctx) as c:
        before = k.lookup(c, ("SIM-ATLAS", "oi", ASOF - 30 * k.DAY - STEP))
        assert before["status"] == "missing" and before["action"] == "outside_retention"
        assert k.lookup(c, ("SIM-ATLAS", "oi", ASOF - 30 * k.DAY))["action"] == "recover"
        assert k.lookup(c, ("SIM-ATLAS", "klines", ASOF - 30 * k.DAY - STEP))["action"] == "recover"


def test_unrelated_revision_and_new_observation_between_review_and_claim(tmp_path):
    ctx = lab(tmp_path, 2)
    bootstrap(ctx)
    m = k.publish(ctx)
    key = ("SIM-ATLAS", "oi", FOCUS)
    p = plans.prepare(
        ctx,
        dict(
            token="frozen",
            instance=m["instance"],
            revision=m["rev"],
            ids=[k.identity(m["instance"], *key)],
            query={},
        ),
    )
    run(ctx, "new-fresh", [Task(key[0], key[1], (key[2],))])
    # No intervening catalog publish. The claim transaction must itself see the canonical commit.
    result = plans.execute(ctx, p["doc"]["id"], p["digest"])["result"]
    assert result["counts"] == {"already_present": 1} and result["http_attempts"] == 0
    with k.view(ctx) as c:
        assert c.execute("select count(*) from coverage_attempts").fetchone()[0] == 1
        assert c.execute("select count(*) from raw_files").fetchone()[0] == 1


def test_readback_never_recreates_missing_marker(tmp_path):
    ctx = lab(tmp_path)
    seed(ctx)
    with k.view(ctx) as c:
        m = k.meta(c)
        row = k.lookup(c, ("SIM-NOVA", "oi", FOCUS))
        aid = row["aid"]
        sid = row["sid"]
    p = plans.prepare(
        ctx,
        dict(
            token="uncertain",
            instance=m["instance"],
            revision=m["rev"],
            query={},
            ids=[k.identity(m["instance"], "SIM-NOVA", "oi", FOCUS)],
        ),
    )

    def drift(stage, t, a):
        if stage == "before_write":
            with j.connection(ctx.db, write=True) as c:
                c.execute("delete from v2_capture_commits where attempt=?", (aid,))

    result = plans.execute(replace(ctx, hook=drift), p["doc"]["id"], p["digest"])
    assert result["result"]["http_attempts"] == 0 and result["result"]["counts"] == {"unknown": 1}
    with k.view(ctx) as c:
        assert not c.execute("select 1 from v2_capture_commits where attempt=?", (aid,)).fetchone()
        assert (
            c.execute(
                "select raw_file_id from oi_observations where symbol=? and bucket_end_ms=?",
                ("SIM-NOVA", FOCUS),
            ).fetchone()[0]
            == sid
        )
        assert not k.period(c, k.identity(m["instance"], "SIM-NOVA", "oi", FOCUS))["quality"][
            "ready"
        ]
