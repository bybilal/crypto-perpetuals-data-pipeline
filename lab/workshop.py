"""Synthetic-only process entry point; every invocation requires the offline Python guard."""

from phase2_fixture import Reply
from io import BytesIO
import json
import os
import sys
import threading
import uuid
from dataclasses import replace
from pathlib import Path
from phase2_fixture import Feed, fleet, Task, STEP, FOCUS, DAY
from crypto_pipeline.access_breaker import save
from crypto_pipeline.parallel import catalog as k, journal as j, control, plans
from crypto_pipeline.parallel.engine import run
from crypto_pipeline.parallel.model import Limits

ASOF = FOCUS + 30 * 60000
LO = DAY - 6 * k.DAY
HI = DAY + k.DAY
EP = "interruption-01"
NAMES = "SIM-ATLAS SIM-CYGNUS SIM-ORION SIM-VEGA SIM-LYRA SIM-NOVA SIM-DRACO SIM-PAVO".split()


def lab(root, n=10, workers=2, feed=None, hook=None):
    def partial(t, aid, rows):
        # One declared omission in the synthetic transport, with an unknown market cause.
        if (
            t.kind == "recovery"
            and t.symbol == "SIM-ORION"
            and t.dataset == "oi"
            and FOCUS - 6 * STEP in t.targets
        ):
            return [r for r in rows if r["timestamp"] != FOCUS - 6 * STEP]
        if (
            t.kind == "recovery"
            and t.symbol == "SIM-DRACO"
            and t.dataset == "klines"
            and FOCUS - 8 * STEP in t.targets
        ):
            return Reply(t.symbol, t.dataset, BytesIO(b""), 503, {})
        return rows

    items = list(fleet(n, LO))
    if n >= 4:
        items[-1] = replace(items[-1], start=DAY - 2 * k.DAY + STEP)
    return k.Lab(
        root,
        tuple(items),
        feed or Feed(partial),
        Limits(
            workers=workers,
            retry_ms=15,
            admission_seconds=5,
            io_seconds=2,
            drain_seconds=1,
            task_seconds=8,
        ),
        now=lambda: ASOF,
        hook=hook or (lambda *a: None),
    )


def bootstrap(ctx):
    if ctx.db.exists():
        raise ValueError("Laboratory already exists")
    j.initialize(ctx)
    save(dict(version=1, suspended=False, cleared_run_id="invented-laboratory"), ctx.breaker)
    k.initialize(ctx, "gallery-017-" + uuid.uuid4().hex[:12], LO, HI)


def seed(ctx):
    bootstrap(ctx)

    def inject(stage, t, aid):
        if (
            t
            and stage == "before_commit"
            and t.symbol in NAMES[:2]
            and t.targets[0] in (FOCUS, FOCUS - 1 * k.DAY, FOCUS - 2 * k.DAY, FOCUS - 3 * k.DAY)
        ):
            raise OSError("Injected write rollback")
        if t and stage == "before_ack" and t.symbol == "SIM-NOVA":
            raise OSError("Injected missing acknowledgement")

    c = replace(ctx, hook=inject)
    # The two admitted pages survive operator pause. Their bytes reach independent writer outcomes.
    both = threading.Barrier(3)
    release = threading.Event()
    report = {}

    def paused_transport(t, aid, rows):
        both.wait(3)
        release.wait(3)

    active = replace(c, transport=Feed(paused_transport))
    jobs = [Task("SIM-ATLAS", "oi", (FOCUS, FOCUS + STEP)), Task("SIM-VEGA", "klines", (FOCUS,))]
    thread = threading.Thread(
        target=lambda: report.update(first=run(active, "overlap-at-pause", jobs))
    )
    thread.start()
    both.wait(3)
    try:
        report["requested"] = control.pause(
            ctx, EP, "Operator review during two admitted requests", 20
        )
    finally:
        release.set()
    thread.join(6)
    if thread.is_alive():
        raise RuntimeError("Pause scenario timed out")
    report["drain"] = control.pause(ctx, EP, "Operator review during two admitted requests", 200)
    report["resume"] = control.resume(ctx, EP)
    report["fresh"] = run(ctx, "fresh-after-resume", [Task("SIM-VEGA", "oi", (FOCUS + STEP,))])
    tasks = []
    for i in ctx.instruments:
        for ds in ("oi", "klines"):
            tasks.append(Task(i.symbol, ds, tuple(range(FOCUS - 3 * STEP, FOCUS, STEP))))
    report["healthy"] = run(ctx, "healthy-peers", tasks)
    report["failed"] = run(
        c,
        "preserved-history",
        [
            Task("SIM-CYGNUS", "klines", (FOCUS - k.DAY, FOCUS - k.DAY + STEP)),
            Task("SIM-ATLAS", "oi", (FOCUS - 2 * k.DAY, FOCUS - 2 * k.DAY + STEP)),
            Task("SIM-ATLAS", "oi", (FOCUS - k.DAY, FOCUS - k.DAY + STEP)),
            Task("SIM-CYGNUS", "klines", (FOCUS, FOCUS + STEP)),
            Task("SIM-ATLAS", "oi", (FOCUS - 3 * k.DAY, FOCUS - 3 * k.DAY + STEP)),
            Task("SIM-CYGNUS", "klines", (FOCUS - 2 * k.DAY, FOCUS - 2 * k.DAY + STEP)),
            Task("SIM-NOVA", "oi", (FOCUS,)),
            Task("SIM-LYRA", "oi", (FOCUS,)),
            Task("SIM-VEGA", "oi", (ASOF,)),
        ],
    )
    with j.connection(ctx.db) as conn:
        aid = conn.execute(
            "SELECT a.id FROM attempts a JOIN tasks t ON t.id=a.task WHERE t.op='preserved-history' AND t.symbol='SIM-LYRA'"
        ).fetchone()[0]
    path = ctx.raw / "v2" / aid / "body.json"
    data = path.read_bytes()
    path.write_bytes(data.replace(b"87012", b"87013", 1))

    fail = replace(
        ctx, transport=Feed(lambda t, a, r: Reply(t.symbol, t.dataset, BytesIO(b""), 503, {}))
    )
    report["failed_duplicate"] = run(
        fail, "failed-duplicate", [Task("SIM-VEGA", "klines", (FOCUS,))]
    )
    report["evidence"] = k.publish(ctx)
    return report


def request(ctx, cmd, p):
    if cmd == "initialize":
        return seed(ctx)
    if not ctx.db.is_file():
        raise ValueError("Missing workshop database")
    if cmd == "prepare":
        return plans.prepare(ctx, p)
    if cmd == "execute":
        return plans.execute(ctx, p.get("id"), p.get("digest"))
    if cmd == "pause":
        return control.pause(ctx, p.get("id"), p.get("reason"), p.get("wait_ms", 250))
    if cmd == "resume":
        return control.resume(ctx, p.get("id"))
    if cmd == "disposition":
        from crypto_pipeline.parallel.disposition import review

        return review(ctx, p.get("operation"), confirm=p.get("confirm"))
    if cmd == "publish":
        return k.publish(ctx)
    with k.view(ctx) as c:
        m = k.meta(c)
        if "revision" in p and p["revision"] != m["rev"]:
            raise k.Conflict("Coverage publication changed")
        if cmd == "bootstrap":
            return dict(
                meta=m,
                registry=k.REGISTRY,
                version=k.SEMANTICS,
                budgets=plans.CAPS,
                instruments=[
                    dict(r) for r in c.execute("SELECT * FROM instruments ORDER BY symbol")
                ],
            )
        if cmd == "query":
            return k.discover(c, p.get("query", {}), p.get("cursor"), p.get("limit", 36))
        if cmd == "matrix":
            return k.matrix(c, p["symbol"], p["day"], p.get("query", {}))
        if cmd == "period":
            from crypto_pipeline.parallel.incidents import observed

            return dict(**k.period(c, p["id"]), incidents=observed(c, k.key_for(m, p["id"])))
        if cmd == "plan":
            return plans.plan(c, p["id"])
        if cmd == "match":
            ids = p.get("ids", [])
            if not isinstance(ids, list) or len(ids) > 64:
                raise ValueError("Match limit is 64")
            clause, args = k.where(k.normalize(c, p.get("query", {})))
            # Single bounded set join for the whole selection, independent of pagination.
            keys = [k.key_for(m, x) for x in ids]
            rows = c.execute(
                "SELECT symbol,ds,end FROM target WHERE "
                + clause
                + " AND (symbol,ds,end) IN (SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]'),json_extract(value,'$[2]') FROM json_each(?))",
                [*args, k.pack(keys)],
            )
            return dict(
                revision=m["rev"],
                matches=[k.identity(m["instance"], *r, m["provider"]) for r in rows],
            )
        if cmd == "activity":
            from crypto_pipeline.parallel.incidents import observed

            recent = lambda sql: [dict(r) for r in c.execute(sql)]
            return dict(
                meta=m,
                remaining=control.counts(c),
                incidents=observed(c),
                gate=c.execute("SELECT stop FROM config").fetchone()[0],
                episodes=recent("SELECT * FROM episodes ORDER BY requested DESC LIMIT 16"),
                relations=recent("SELECT * FROM episode_ops ORDER BY rowid DESC LIMIT 32"),
                waves=recent("SELECT id,status,result FROM plans ORDER BY rowid DESC LIMIT 16"),
                queues=recent("SELECT kind,state,count(*) AS count FROM tasks GROUP BY kind,state"),
                events=recent(
                    "SELECT op,attempt,at,kind,detail FROM events WHERE kind IN ('admitted','write_failed','request_failed','provider_stop','readback_ack','operator_pause','operator_resume') ORDER BY seq DESC LIMIT 30"
                ),
            )
        if cmd == "fleet":
            clause, args = k.where(k.normalize(c, p.get("query", {})))
            items = [
                dict(r)
                for r in c.execute(
                    "SELECT symbol,count(*) AS matching,sum(sid IS NOT NULL) AS present,sum(status='write_failed_preserved') AS preserved FROM target WHERE "
                    + clause
                    + " GROUP BY symbol ORDER BY symbol LIMIT 80",
                    args,
                )
            ]
            return dict(revision=m["rev"], items=items) if p.get("envelope") else items
    raise ValueError("Unknown command")


def main():
    if os.environ.get("ENGINE_LAB_GUARDED") != "1":
        raise SystemExit("Use the guarded workshop launcher")
    root = Path(os.environ["ENGINE_LAB_ROOT"]).resolve(strict=True)
    if not (root / ".phase3-synthetic").is_file():
        raise SystemExit("Missing explicit synthetic marker")
    payload = json.loads(sys.stdin.buffer.read(131073))
    try:
        result = request(lab(root / "working"), sys.argv[1], payload)
    except (k.Conflict, BlockingIOError) as e:
        result = dict(error=str(e) or "Action already active", code=409)
    except (ValueError, KeyError, TypeError) as e:
        result = dict(error=str(e), code=422)
    print(json.dumps(result, separators=(",", ":")))


if __name__ == "__main__":
    main()
