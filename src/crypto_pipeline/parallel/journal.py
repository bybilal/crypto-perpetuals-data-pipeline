"""Durable admission, bounded reservations and target/attempt evidence."""

from contextlib import contextmanager
import hashlib
import fcntl
import json
import os
import sqlite3
import uuid
from .model import STEP, Task, utc_ms
from ..access_breaker import read as read_breaker, save as save_breaker
from ..storage.migrations import apply_migrations
from ..cycle_migration import migrate

SCHEMA = """
CREATE TABLE IF NOT EXISTS config(id INTEGER PRIMARY KEY CHECK(id=1),version INTEGER NOT NULL,policy TEXT NOT NULL,generation INTEGER NOT NULL DEFAULT 0,stop TEXT,stopped_ms INTEGER,floor_weight INTEGER DEFAULT 0,floor_at INTEGER DEFAULT 0,last_quota INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS weight_readings(at_quota INTEGER,weight INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS weight_window ON weight_readings(at_quota);
CREATE TABLE IF NOT EXISTS instruments(symbol TEXT PRIMARY KEY,native TEXT NOT NULL,quote TEXT NOT NULL,start INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS operations(id TEXT PRIMARY KEY,kind TEXT NOT NULL,started INTEGER NOT NULL,ended INTEGER,status TEXT NOT NULL,plan_digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tasks(id INTEGER PRIMARY KEY,op TEXT NOT NULL REFERENCES operations(id),symbol TEXT NOT NULL,ds TEXT NOT NULL,kind TEXT NOT NULL,targets TEXT NOT NULL,first_end INTEGER,request_weight INTEGER NOT NULL,queued INTEGER NOT NULL,eligible INTEGER NOT NULL,state TEXT NOT NULL,tries INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS ownership_lookup ON tasks(symbol,ds,first_end)
WHERE state IN ('queued','retry','admitted','captured','evidence_unknown','commit_unconfirmed');
CREATE TABLE IF NOT EXISTS local_pages(
    op TEXT NOT NULL REFERENCES active_local(op),attempt TEXT NOT NULL REFERENCES attempts(id),
    symbol TEXT NOT NULL,ds TEXT NOT NULL,lo INTEGER NOT NULL,hi INTEGER NOT NULL,
    PRIMARY KEY(op,attempt));
CREATE INDEX IF NOT EXISTS local_scope ON local_pages(symbol,ds,lo,hi);
CREATE INDEX IF NOT EXISTS task_queue ON tasks(op,state,eligible,kind,first_end,id);
CREATE TABLE IF NOT EXISTS attempts(id TEXT PRIMARY KEY,task INTEGER NOT NULL REFERENCES tasks(id),number INTEGER NOT NULL,generation INTEGER NOT NULL,worker TEXT NOT NULL,admitted INTEGER NOT NULL,quota_at INTEGER NOT NULL,weight INTEGER NOT NULL,oi INTEGER NOT NULL,reserved INTEGER NOT NULL,state TEXT NOT NULL,code INTEGER,reason TEXT,received INTEGER,path TEXT,digest TEXT,bytes INTEGER,ack INTEGER,repair TEXT,UNIQUE(task,number));
CREATE TABLE IF NOT EXISTS metadata_windows(window_ms INTEGER PRIMARY KEY,attempt TEXT UNIQUE NOT NULL REFERENCES attempts(id));
CREATE INDEX IF NOT EXISTS attempt_task ON attempts(task);
CREATE INDEX IF NOT EXISTS attempt_reserved ON attempts(reserved) WHERE reserved>0;
CREATE INDEX IF NOT EXISTS attempt_quota ON attempts(quota_at);
CREATE INDEX IF NOT EXISTS attempt_pending ON attempts(state,admitted);
CREATE TABLE IF NOT EXISTS members(attempt TEXT REFERENCES attempts(id),ordinal INTEGER,market_ms INTEGER,cover_ms INTEGER,valid INTEGER,reason TEXT,PRIMARY KEY(attempt,ordinal));
CREATE INDEX IF NOT EXISTS member_match ON members(attempt,cover_ms);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY,op TEXT NOT NULL,attempt TEXT,at INTEGER NOT NULL,kind TEXT NOT NULL,detail TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS event_by_attempt ON events(attempt,seq);
CREATE INDEX IF NOT EXISTS connection_incidents ON events(seq DESC)
WHERE kind='request_failed' AND json_extract(detail,'$.classification') IN ('network','timeout');
"""
CORE = """CREATE TABLE IF NOT EXISTS v2_capture_commits(
attempt TEXT PRIMARY KEY, operation TEXT NOT NULL, source_id INTEGER REFERENCES raw_files(id),
metadata_id INTEGER REFERENCES metadata_sources(id), dispositions TEXT NOT NULL, commit_ms INTEGER);
"""


@contextmanager
def connection(path, *, write=False, timeout=0.25):
    c = sqlite3.connect(path, timeout=timeout)
    c.row_factory = sqlite3.Row
    try:
        c.execute("PRAGMA foreign_keys=ON")
        if write:
            c.execute("BEGIN IMMEDIATE")
        yield c
        if write:
            c.commit()
    except BaseException:
        c.rollback()
        raise
    finally:
        c.close()


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def alarm(ctx, reason):
    ctx.stop_signal.set()
    path = ctx.ops.parent / "evidence-stop"
    try:
        with path.open("x") as f:
            f.write(reason)
            f.flush()
            os.fsync(f.fileno())
        fsync_dir(path.parent)
    except FileExistsError:
        pass


def initialize(ctx):
    for path in (ctx.db.parent, ctx.ops.parent, ctx.raw / "v2", ctx.root / "logs"):
        path.mkdir(parents=True, exist_ok=True)
    from . import control

    ctx.breaker.parent.mkdir(parents=True, exist_ok=True)
    with connection(ctx.db) as c:
        c.row_factory = None
        apply_migrations(c)
        migrate(c)
        c.executescript("BEGIN IMMEDIATE;" + CORE + "COMMIT;")
        c.execute("PRAGMA journal_mode=WAL")
    with connection(ctx.ops) as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.executescript("BEGIN IMMEDIATE;" + SCHEMA + control.SCHEMA + "COMMIT;")
        c.execute("BEGIN IMMEDIATE")
        policy = json.dumps(
            {
                k: getattr(ctx.limits, k)
                for k in (
                    "slots",
                    "body_bytes",
                    "ready_bytes",
                    "weight",
                    "oi",
                    "reserve",
                    "workers",
                )
            },
            sort_keys=True,
        )
        if ctx.limits.metadata_bytes is not None:
            policy = json.dumps(
                {**json.loads(policy), "metadata_bytes": ctx.limits.metadata_bytes}, sort_keys=True
            )
        c.execute("INSERT OR IGNORE INTO config(id,version,policy) VALUES(1,1,?)", (policy,))
        if tuple(c.execute("SELECT version,policy FROM config").fetchone()) != (1, policy):
            raise ValueError("Cooperating dispatchers must share a version and admission policy")
        # A bound manifest uses the canonical contract/monitoring registry. Keep the frozen
        # canary registry intact while sharing reservations, stops and physical request weights.
        if not getattr(ctx, "canonical_registry", False):
            for i in ctx.instruments:
                c.execute(
                    "INSERT OR IGNORE INTO instruments VALUES(?,?,?,?)",
                    (i.symbol, i.native, i.quote, i.start),
                )
            if {tuple(r) for r in c.execute("SELECT * FROM instruments")} != {
                (i.symbol, i.native, i.quote, i.start) for i in ctx.instruments
            }:
                raise ValueError("Instrument registry differs")
        c.commit()


def event(c, op, aid, kind, **detail):
    c.execute(
        "INSERT INTO events(op,attempt,at,kind,detail) VALUES(?,?,?,?,?)",
        (op, aid, utc_ms(), kind, json.dumps(detail, separators=(",", ":"))),
    )


def task_for(r):
    return Task(r["symbol"], r["ds"], tuple(json.loads(r["targets"])), r["kind"])


def bounds(task):
    return (task.targets[0], task.targets[-1]) if task.targets else (0, 0)


def page_owner(c, symbol, ds, lo, hi, *, op=None, plan=None, original_task=None):
    """One ledger per environment/provider/5m. Serialize the entire outbound page envelope."""
    if c.execute("SELECT 1 FROM sqlite_schema WHERE name='plan_claims'").fetchone():
        claim = c.execute(
            """SELECT p.plan FROM plan_claims p WHERE symbol=? AND ds=? AND end BETWEEN ? AND ?
               AND p.plan IS NOT ? AND NOT EXISTS
               (SELECT 1 FROM plan_steps s WHERE s.plan=p.plan AND s.op=?) LIMIT 1""",
            (symbol, ds, lo, hi, plan, op),
        ).fetchone()
        if claim:
            return claim[0]
    local = c.execute(
        "SELECT op FROM local_pages WHERE symbol=? AND ds=? AND lo<=? AND hi>=? AND op IS NOT ? LIMIT 1",
        (symbol, ds, hi, lo, op),
    ).fetchone()
    if local:
        return local[0]
    row = c.execute(
        """SELECT op FROM tasks WHERE symbol=? AND ds=? AND coalesce(first_end,0)<=?
           AND coalesce(json_extract(targets,'$[#-1]'),0)>=? AND id IS NOT ?
           AND state IN ('queued','retry','admitted','captured','evidence_unknown','commit_unconfirmed')
           ORDER BY id LIMIT 1""",
        (symbol, ds, hi, lo, original_task),
    ).fetchone()
    return row[0] if row else None


def recovery_disposition(ctx, c, task):
    """Recheck at the point of admission. A partial page needs a new exact plan."""
    from contextlib import nullcontext
    from ..gaps import STREAMS

    with nullcontext(c) if ctx.ops == ctx.db else connection(ctx.db) as core:
        found = core.execute(
            f"SELECT count(*) FROM {STREAMS[task.dataset]} WHERE symbol=? AND bucket_end_ms IN "
            "(SELECT value FROM json_each(?))",
            (task.symbol, json.dumps(task.targets)),
        ).fetchone()[0]
    if found:
        return "already_present" if found == len(task.targets) else "deferred_partial_page"
    saved = c.execute(
        """SELECT 1 FROM attempts a JOIN tasks t ON t.id=a.task JOIN members m ON m.attempt=a.id
           WHERE t.symbol=? AND t.ds=? AND a.state='write_failed' AND a.digest IS NOT NULL
           AND m.valid=1 AND m.cover_ms IN (SELECT value FROM json_each(?)) LIMIT 1""",
        (task.symbol, task.dataset, json.dumps(task.targets)),
    ).fetchone()
    if saved:
        return "deferred_local_review"
    return None


def enqueue(c, ctx, op, tasks):
    pending = c.execute("""SELECT count(*) FROM tasks t JOIN operations o ON o.id=t.op
        WHERE o.status='running' AND t.state IN ('queued','retry','admitted','captured')""").fetchone()[
        0
    ]
    if pending + len(tasks) > ctx.limits.max_tasks:
        raise ValueError("Aggregate task queue budget exceeded")
    instruments = {i.symbol: i for i in ctx.instruments}
    for t in tasks:
        if t.dataset != "metadata" and (
            t.symbol not in instruments or t.targets[0] < instruments[t.symbol].start
        ):
            raise ValueError("Task is outside monitored instrument scope")
        lo, hi = bounds(t)
        owner = page_owner(c, t.symbol, t.dataset, lo, hi, op=op)
        state = "deferred_shared" if owner else "queued"
        c.execute(
            "INSERT INTO tasks(op,symbol,ds,kind,targets,first_end,request_weight,queued,eligible,state) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                op,
                t.symbol,
                t.dataset,
                t.kind,
                json.dumps(t.targets),
                t.targets[0] if t.targets else None,
                t.weight,
                utc_ms(),
                ctx.quota_clock(),
                state,
            ),
        )
        if owner:
            event(
                c,
                op,
                None,
                state,
                owner=owner,
                symbol=t.symbol,
                dataset=t.dataset,
                targets=t.targets,
                retained_intent=t.kind,
            )

    if (
        c.execute("SELECT count(*) FROM tasks WHERE op=?", (op,)).fetchone()[0]
        > ctx.limits.max_tasks
    ):
        raise ValueError("Task budget exceeded")


def register(ctx, op, tasks, kind="collection", scope=None):
    if (
        not isinstance(op, str)
        or not 1 <= len(op) <= 128
        or kind not in ("collection", "recovery", "repair")
    ):
        raise ValueError("Invalid operation")
    digest = hashlib.sha256(
        json.dumps(
            [[(t.symbol, t.dataset, t.targets, t.kind) for t in tasks], scope], sort_keys=True
        ).encode()
        if scope is not None
        else json.dumps([(t.symbol, t.dataset, t.targets, t.kind) for t in tasks]).encode()
    ).hexdigest()
    with connection(ctx.ops, write=True) as c:
        old = c.execute("SELECT plan_digest,kind FROM operations WHERE id=?", (op,)).fetchone()
        if old:
            if tuple(old) != (digest, kind):
                raise ValueError("Conflicting operation identity")
            return False
        c.execute(
            "INSERT INTO operations VALUES(?,?,?,NULL,'running',?)", (op, kind, utc_ms(), digest)
        )
        if kind != "repair":
            c.execute(
                "INSERT INTO dispatch_leases VALUES(?,?)",
                (op, utc_ms() + int(ctx.limits.admission_seconds * 1000)),
            )
        if kind == "collection":
            episode = c.execute(
                "SELECT id FROM episodes WHERE rowid=(SELECT max(rowid) FROM episodes) AND resume IS NOT NULL AND first_fresh IS NULL"
            ).fetchone()
            if episode:
                c.execute("INSERT INTO episode_ops VALUES(?,?,'after_resume')", (episode[0], op))
        enqueue(c, ctx, op, tasks)
        event(c, op, None, "claimed", tasks=len(tasks))
    return True


@contextmanager
def gate_lock(ctx):
    # Same stable cross-process lock path as the serial breaker. No HTTP, sleep or writer work inside.
    with ctx.breaker.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def admission(ctx, op, worker, deadline):
    limits = ctx.limits
    with gate_lock(ctx), connection(ctx.ops, write=True, timeout=0.05) as c:
        import time

        if time.monotonic() >= deadline:
            return None
        gate = c.execute("SELECT * FROM config").fetchone()
        legacy = read_breaker(ctx.breaker) if ctx.breaker.is_file() else {"suspended": True}
        if (
            ctx.stop_signal.is_set()
            or gate["stop"]
            or legacy["suspended"]
            or (ctx.ops.parent / "evidence-stop").exists()
        ):
            c.execute(
                "UPDATE tasks SET state='stopped' WHERE op=? AND state IN ('queued','retry')", (op,)
            )
            return None
        if getattr(ctx, "requires_page_readback", False):
            # The writer publishes state, ack and its receipt in one transaction. A
            # failed or uncertain page closes this operation, including after restart.
            previous = c.execute(
                """SELECT a.id, a.state FROM attempts a JOIN tasks t ON t.id=a.task
                   WHERE t.op=? AND (a.state<>'stored' OR a.ack IS NULL)
                   ORDER BY a.admitted, a.id LIMIT 1""",
                (op,),
            ).fetchone()
            if previous is not None:
                if previous["state"] not in ("admitted", "captured", "validated"):
                    withheld = c.execute(
                        "UPDATE tasks SET state='stopped' WHERE op=? AND state IN ('queued','retry')",
                        (op,),
                    ).rowcount
                    if withheld:
                        event(c, op, previous["id"], "admission_stopped",
                              reason="previous_page_unverified", page_state=previous["state"],
                              withheld=withheld)
                return None
        from .control import disk_ok

        pause = c.execute("SELECT id FROM episodes WHERE resume IS NULL").fetchone()
        if pause or not disk_ok(ctx):
            changed = c.execute(
                "UPDATE tasks SET state='deferred' WHERE op=? AND state IN ('queued','retry')",
                (op,),
            ).rowcount
            if changed:
                event(
                    c,
                    op,
                    None,
                    "admission_deferred",
                    cause="operator_pause" if pause else "disk_floor",
                    tasks=changed,
                )
                if pause:
                    c.execute(
                        "INSERT OR IGNORE INTO episode_ops VALUES(?,?,'blocked')", (pause[0], op)
                    )
            return None
        now = ctx.quota_clock()
        c.execute(
            "UPDATE tasks SET state='deferred' WHERE op=? AND state IN ('queued','retry') AND queued<?",
            (op, utc_ms() - int(limits.task_seconds * 1000)),
        )
        if now < gate["last_quota"]:
            return None
        slots, used, active = c.execute(
            "SELECT count(*),coalesce(sum(reserved),0),coalesce(sum(state='admitted'),0) FROM attempts WHERE reserved>0"
        ).fetchone()
        if (
            active >= limits.workers
            or slots >= limits.slots
            or used + limits.body_bytes > limits.ready_bytes
        ):
            return None
        recent = c.execute(
            "SELECT coalesce(sum(CASE WHEN quota_at>? THEN weight ELSE 0 END),0),coalesce(sum(oi),0),coalesce(sum(CASE WHEN quota_at>=? THEN weight ELSE 0 END),0) FROM attempts WHERE quota_at>?",
            (now - 60000, gate["floor_at"], now - 300000),
        ).fetchone()
        external = c.execute(
            "SELECT coalesce(max(weight),0) FROM weight_readings WHERE at_quota>?", (now - 60000,)
        ).fetchone()[0]
        # Headers include some of our requests; deliberately count that overlap twice.
        weight = recent[0] + external
        # After a burst of fresh work, one eligible expiring OI page can progress.
        turns = c.execute("SELECT count(*) FROM attempts").fetchone()[0]
        # Filter numeric reservations in SQL, so the gate never parses an entire pending plan.
        # Allow one urgent slot when the pool has space beyond the configured worker count.
        history_full = slots >= limits.slots - 1 and limits.slots > limits.workers
        metadata_pending = False
        if getattr(ctx, "manifest_slot", None):
            metadata_state = c.execute(
                "SELECT state FROM tasks WHERE op=? AND ds='metadata'", (op,)
            ).fetchone()[0]
            metadata_pending = metadata_state not in ("stored", "cache_hit")
            if metadata_pending and metadata_state not in ("queued", "admitted", "captured"):
                c.execute("UPDATE tasks SET state='stopped' WHERE op=? AND state='queued'", (op,))
                return None
        candidate = c.execute(
            """SELECT id,op FROM tasks WHERE op IN (SELECT op FROM dispatch_leases WHERE until_ms>=?) AND state IN ('queued','retry') AND eligible<=?
          AND (?=0 OR op!=? OR ds='metadata')
          AND CASE WHEN ds='metadata' THEN ? ELSE ? END <= ?
          AND (kind!='recovery' OR ?=0)
          AND request_weight + CASE WHEN kind='recovery' THEN ? ELSE 0 END <= ?
          AND (ds='oi') + CASE WHEN kind='recovery' THEN ? ELSE 0 END <= ?
          ORDER BY CASE WHEN kind='recovery' AND ?%5=4 THEN 0 WHEN kind!='recovery' THEN 1 ELSE 2 END,
          CASE WHEN ds='oi' THEN 0 ELSE 1 END,first_end,id LIMIT 1""",
            (
                utc_ms(),
                now,
                int(metadata_pending),
                op,
                limits.response_bytes("metadata"),
                limits.body_bytes,
                limits.ready_bytes - used,
                history_full,
                limits.reserve,
                limits.weight - weight,
                limits.reserve,
                limits.oi - recent[1],
                turns,
            ),
        ).fetchone()
        if candidate and candidate["op"] == op:
            row = c.execute("SELECT * FROM tasks WHERE id=?", (candidate[0],)).fetchone()
            task = task_for(row)
            if task.kind == "recovery":
                disposition = recovery_disposition(ctx, c, task)
                if disposition:
                    c.execute("UPDATE tasks SET state=? WHERE id=?", (disposition, row["id"]))
                    event(
                        c,
                        op,
                        None,
                        disposition,
                        symbol=task.symbol,
                        dataset=task.dataset,
                        targets=task.targets,
                    )
                    return None
            window_ms = ctx.now() // STEP * STEP
            if task.dataset == "metadata":
                previous = c.execute(
                    "SELECT attempt FROM metadata_windows WHERE window_ms=?", (window_ms,)
                ).fetchone()
                if previous:
                    c.execute("UPDATE tasks SET state='deferred_shared' WHERE id=?", (row["id"],))
                    event(
                        c, op, None, "metadata_window_spent", window_ms=window_ms, prior=previous[0]
                    )
                    return None
            aid = uuid.uuid4().hex
            c.execute(
                """INSERT INTO attempts(id,task,number,generation,worker,admitted,quota_at,weight,oi,reserved,state)
                         VALUES(?,?,?,?,?,?,?,?,?,?,'admitted')""",
                (
                    aid,
                    row["id"],
                    row["tries"] + 1,
                    gate["generation"],
                    worker,
                    utc_ms(),
                    now,
                    task.weight,
                    int(task.dataset == "oi"),
                    limits.response_bytes(task.dataset),
                ),
            )
            if task.dataset == "metadata":
                c.execute("INSERT INTO metadata_windows VALUES(?,?)", (window_ms, aid))
            c.execute("UPDATE config SET last_quota=? WHERE id=1", (now,))
            c.execute("UPDATE tasks SET tries=tries+1,state='admitted' WHERE id=?", (row["id"],))
            event(
                c,
                op,
                aid,
                "admitted",
                worker=worker,
                used_weight=weight + task.weight,
                used_oi=recent[1] + int(task.dataset == "oi"),
                slots=slots + 1,
                reserved_bytes=used + limits.response_bytes(task.dataset),
                active=active + 1,
                queue_ms=utc_ms() - row["queued"],
            )
            return aid, task
    return None


def trip(ctx, op, aid, code):
    # Publish a durable fail-closed marker before waiting for a contending short transaction.
    ctx.stop_signal.set()
    try:
        alarm(ctx, f"HTTP {code}")
    except OSError:
        pass  # Try the independent legacy breaker and SQLite stop below.
    with ctx.breaker.with_suffix(".lock").open("a") as lock:
        import time

        until = time.monotonic() + 0.25
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= until:
                    raise TimeoutError("Stop marker durable; breaker ledger lock unavailable")
                time.sleep(0.002)
        old = read_breaker(ctx.breaker)
        if not old["suspended"]:
            from datetime import datetime, timezone

            save_breaker(
                dict(
                    version=1,
                    suspended=True,
                    http_status=code,
                    reason=f"HTTP {code}",
                    first_detected_at=datetime.now(timezone.utc).isoformat(),
                    first_run_id=op,
                ),
                ctx.breaker,
            )
        with connection(ctx.ops, write=True) as c:
            c.execute(
                "UPDATE config SET generation=generation+1,stop=?,stopped_ms=? WHERE id=1 AND stop IS NULL",
                (f"HTTP {code}", utc_ms()),
            )
            event(c, op, aid, "provider_stop", status=code)
