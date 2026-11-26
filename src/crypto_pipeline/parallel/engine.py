"""Two bounded fetch workers with durable handoff to one canonical writer."""

import fcntl
import hashlib
import sqlite3
import threading
import time
from . import journal as j
from .capture import fetch
from .model import utc_ms
from .writer import process, writer_lock
from ..cycle_collector import cached_metadata


def claim_handle(ctx, op):
    path = ctx.ops.parent / ("claim-" + hashlib.sha256(op.encode()).hexdigest() + ".lock")
    handle = path.open("a")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BaseException:
        handle.close()
        raise
    return handle


def submit_fresh(ctx, op, tasks):
    from itertools import islice

    tasks = tuple(islice(tasks, ctx.limits.max_tasks + 1))
    if not tasks or len(tasks) > ctx.limits.max_tasks:
        raise ValueError("Invalid bounded fresh task plan")
    if any(t.kind != "fresh" for t in tasks):
        raise ValueError("Only fresh work may be injected")
    with j.connection(ctx.ops, write=True) as c:
        row = c.execute("SELECT status FROM operations WHERE id=?", (op,)).fetchone()
        if not row or row[0] != "running":
            raise ValueError("Operation is closed")
        j.enqueue(c, ctx, op, tasks)
        j.event(c, op, None, "fresh_added", count=len(tasks))


def finish(ctx, op, state):
    with j.connection(ctx.ops) as ledger:
        original = ledger.execute(
            "SELECT kind,started FROM operations WHERE id=?", (op,)
        ).fetchone()
        tasks = list(ledger.execute("SELECT symbol,ds,state FROM tasks WHERE op=?", (op,)))
        admitted = ledger.execute(
            "SELECT 1 FROM attempts a JOIN tasks t ON t.id=a.task WHERE t.op=? LIMIT 1", (op,)
        ).fetchone()
    ended = utc_ms()
    outcome = "succeeded" if state == "complete" else "failed"
    with j.connection(ctx.db, write=True, timeout=0.08) as c:
        mode = {"collection": "online", "recovery": "recovery", "repair": "offline"}[
            original["kind"]
        ]
        if getattr(ctx, "replay_only", False) or getattr(ctx, "offline_collection", False):
            mode = "offline"
        c.execute(
            "INSERT OR IGNORE INTO pipeline_runs VALUES(?,?,NULL,?,NULL,'running',NULL)",
            (op, original["started"], mode),
        )
        c.execute(
            "UPDATE pipeline_runs SET ended_ms=?,status=?,error=? WHERE run_id=?",
            (ended, outcome, None if state == "complete" else state, op),
        )
        if original["kind"] != "repair" and not getattr(ctx, "replay_only", False):
            cycle = hashlib.sha256(op.encode()).hexdigest()
            c.execute(
                "INSERT OR IGNORE INTO collection_cycles VALUES(?,NULL,?,'unknown',?,NULL,?,NULL,NULL,'running')",
                (cycle, op, original["started"], "allowed" if admitted else "unknown"),
            )
            c.execute("INSERT OR IGNORE INTO collection_run_links VALUES(?,?)", (cycle, op))
            c.execute(
                "UPDATE collection_cycles SET ended_ms=?,outcome=? WHERE cycle_id=?",
                (ended, "interrupted" if state == "pending_review" else outcome, cycle),
            )
            by_stream = {}
            for symbol, ds, task_state in tasks:
                by_stream.setdefault((symbol, ds), set()).add(task_state)
            for (symbol, ds), states in by_stream.items():
                status = (
                    "succeeded"
                    if states <= {"stored", "cache_hit", "already_present"}
                    else "skipped"
                    if states
                    <= {
                        "stopped",
                        "deferred_shared",
                        "deferred_local_review",
                        "deferred_partial_page",
                    }
                    else "interrupted"
                    if state == "pending_review"
                    else "failed"
                )
                c.execute(
                    "INSERT OR IGNORE INTO collection_tasks VALUES(?,?,?,?,?)",
                    (
                        cycle,
                        symbol,
                        ds,
                        status,
                        None if status == "succeeded" else ",".join(sorted(states)),
                    ),
                )
    with j.connection(ctx.ops, write=True) as c:
        c.execute("UPDATE operations SET status=?,ended=? WHERE id=?", (state, ended, op))
        fresh_accepted = (
            original["kind"] == "collection"
            and state == "complete"
            and c.execute(
                """SELECT 1 FROM events WHERE op=? AND kind='write_ack' AND
                (coalesce(json_extract(detail,'$.counts.inserted'),0)>0 OR
                 coalesce(json_extract(detail,'$.counts.matching'),0)>0) LIMIT 1""",
                (op,),
            ).fetchone()
        )
        if fresh_accepted:
            c.execute(
                """UPDATE episodes SET first_fresh=? WHERE first_fresh IS NULL AND id IN
                (SELECT episode FROM episode_ops WHERE op=? AND role='after_resume')""",
                (op, op),
            )
        c.execute("DELETE FROM dispatch_leases WHERE op=?", (op,))
        j.event(c, op, None, "operation_closed", status=state)


def run(ctx, op, tasks, *, kind="collection"):
    from itertools import islice

    tasks = tuple(islice(tasks, ctx.limits.max_tasks + 1))
    if not tasks or len(tasks) > ctx.limits.max_tasks:
        raise ValueError("Invalid bounded task plan")
    try:
        handle = claim_handle(ctx, op)
    except BlockingIOError:
        return {"status": "active_claim", "dispatches": 0}
    try:
        if not j.register(ctx, op, tasks, kind):
            handle.close()
            return {"status": "duplicate", "dispatches": 0}
        if not getattr(ctx, "replay_only", False) and any(t.dataset == "metadata" for t in tasks):
            with j.connection(ctx.db) as c:
                cached = cached_metadata(
                    c,
                    ctx.raw,
                    utc_ms(),
                    project_root=ctx.root,
                    symbols=tuple(i.symbol for i in ctx.instruments),
                )
            if cached:
                if getattr(ctx, "manifest_slot", None):
                    ctx.validate_cache(cached)
                with j.connection(ctx.ops, write=True) as c:
                    c.execute(
                        "UPDATE tasks SET state='cache_hit' WHERE op=? AND ds='metadata' AND state='queued'",
                        (op,),
                    )
                    j.event(c, op, None, "metadata_cache_hit", **cached)
    except BaseException:
        handle.close()
        raise
    halt = threading.Event()
    done = threading.Event()
    errors = []
    deadline = getattr(ctx, "admission_until", 0) or time.monotonic() + ctx.limits.admission_seconds

    def fetch_loop(lane):
        while not halt.is_set() and time.monotonic() < deadline:
            try:
                grant = j.admission(ctx, op, lane, deadline)
            except (BlockingIOError, sqlite3.OperationalError) as err:
                if isinstance(err, sqlite3.OperationalError) and "locked" not in str(err).lower():
                    raise
                grant = None
            if grant:
                fetch(ctx, op, *grant)
            else:
                halt.wait(0.004)

    def write_loop():
        while not done.is_set():
            try:
                with writer_lock(ctx):
                    with j.connection(ctx.ops) as c:
                        a = c.execute(
                            """SELECT a.id FROM attempts a JOIN tasks t ON a.task=t.id
                           WHERE t.op=? AND a.state='captured' ORDER BY a.admitted,a.id LIMIT 1""",
                            (op,),
                        ).fetchone()
                    if a:
                        process(ctx, op, a[0])
                        continue
            except BlockingIOError:
                pass
            done.wait(0.003)

    def guarded(fn, *args):
        try:
            fn(*args)
        except BaseException as error:
            errors.append(type(error).__name__ + ": " + str(error)[:160])
            halt.set()
            try:
                j.alarm(ctx, "operational evidence unavailable")
            except OSError:
                pass

    workers = [
        threading.Thread(target=guarded, args=(fetch_loop, f"W{i + 1}"), daemon=True)
        for i in range(ctx.limits.workers)
    ]
    writer = threading.Thread(target=guarded, args=(write_loop,), daemon=True)
    threads = workers + [writer]
    started_threads = []
    try:
        for thread in threads:
            thread.start()
            started_threads.append(thread)
            if getattr(ctx, "workers_started", None):
                ctx.workers_started.set()
        while not halt.is_set() and time.monotonic() < deadline:
            with j.connection(ctx.ops) as c:
                open_tasks = c.execute(
                    "SELECT 1 FROM tasks WHERE op=? AND state IN ('queued','retry','admitted','captured') LIMIT 1",
                    (op,),
                ).fetchone()
            if not open_tasks:
                break
            time.sleep(0.006)
        halt.set()
        drain = min(time.monotonic() + ctx.limits.drain_seconds, getattr(ctx, "drain_until", 0) or float("inf"))
        for thread in workers:
            thread.join(max(0, drain - time.monotonic()))
        while writer.is_alive() and time.monotonic() < drain and not errors:
            with j.connection(ctx.ops) as c:
                remaining = c.execute(
                    "SELECT 1 FROM attempts a JOIN tasks t ON t.id=a.task WHERE t.op=? AND a.state IN ('captured','validated') LIMIT 1",
                    (op,),
                ).fetchone()
            if not remaining:
                break
            time.sleep(0.004)
        done.set()
        writer.join(max(0, drain - time.monotonic()))
        with j.connection(ctx.ops, write=True) as c:
            c.execute(
                "UPDATE tasks SET state='deferred' WHERE op=? AND state IN ('queued','retry')",
                (op,),
            )
            states = dict(
                c.execute("SELECT state,count(*) FROM tasks WHERE op=? GROUP BY state", (op,))
            )
            count = c.execute(
                "SELECT count(*) FROM attempts a JOIN tasks t ON t.id=a.task WHERE t.op=?", (op,)
            ).fetchone()[0]
            handoff_uncertain = c.execute(
                "SELECT 1 FROM events WHERE op=? AND kind='evidence_unknown' LIMIT 1", (op,)
            ).fetchone()
        pending = (
            bool(handoff_uncertain)
            or any(thread.is_alive() for thread in threads)
            or any(
                k in states
                for k in (
                    "admitted",
                    "captured",
                    "deferred",
                    "evidence_unknown",
                    "commit_unconfirmed",
                )
            )
        )
        status = (
            "pending_review"
            if pending or errors
            else "complete"
            if set(states) <= {"stored", "cache_hit", "already_present"}
            else "partial"
        )
        try:
            finish(ctx, op, status)
        except sqlite3.Error as err:
            errors.append("finalization: " + str(err))
            status = "pending_review"
            j.alarm(ctx, "finalization uncertain")
        return dict(status=status, tasks=states, attempts=count, errors=errors)
    finally:
        halt.set()
        done.set()
        if any(thread.is_alive() for thread in started_threads):
            # Never revoke a still-running write or permit a repair to race it.
            def release():
                for thread in started_threads:
                    thread.join()
                handle.close()
                if getattr(ctx, "drained", None):
                    ctx.drained.set()

            threading.Thread(target=release, daemon=True).start()
        else:
            handle.close()
            if getattr(ctx, "drained", None):
                ctx.drained.set()


def repair(ctx, operation, *, limit=32, attempt=None, after=None, binding=None, readback=False):
    if not 1 <= limit <= 128:
        raise ValueError("Repair bound must be 1..128")
    try:
        handle = claim_handle(ctx, "local-owner:" + operation)
    except BlockingIOError:
        return {"status": "active_claim", "refetches": 0}
    with handle:
        return _reserved_repair(ctx, operation, limit, attempt, after, binding, readback)


def _reserved_repair(ctx, operation, limit, attempt, after, binding, readback):
    from .control import disk_ok

    with j.connection(ctx.ops, write=True) as c:
        if c.execute("SELECT 1 FROM episodes WHERE resume IS NULL").fetchone() or not disk_ok(ctx):
            return {"status": "deferred", "refetches": 0}
        if c.execute("SELECT 1 FROM active_local WHERE op=?", (operation,)).fetchone():
            return {"status": "active_claim", "refetches": 0}
        c.execute("INSERT INTO active_local VALUES(?,?)", (operation, utc_ms()))
    try:
        result = _repair(ctx, operation, limit, attempt, after, binding, readback)
    except ValueError:
        # A conflicting idempotency token is rejected before acquiring a page.
        with j.connection(ctx.ops, write=True) as c:
            c.execute(
                "DELETE FROM active_local WHERE op=? AND NOT EXISTS "
                "(SELECT 1 FROM local_pages WHERE op=?)",
                (operation, operation),
            )
        raise
    with j.connection(ctx.ops, write=True) as c:
        c.execute("DELETE FROM local_pages WHERE op=?", (operation,))
        c.execute("DELETE FROM active_local WHERE op=?", (operation,))
    return result


def _repair(ctx, operation, limit, attempt, after, binding, readback):
    if not j.register(ctx, operation, (), "repair", [limit, attempt, after, binding, readback]):
        return {"status": "duplicate", "refetches": 0}
    with j.connection(ctx.ops, write=True) as c:
        rows = c.execute(
            """SELECT a.id AS aid,t.* FROM attempts a JOIN tasks t ON t.id=a.task
           WHERE (a.state IN ('admitted','captured','validated','write_failed','commit_unconfirmed','evidence_unknown','integrity_failed')
              OR (a.state='stored' AND EXISTS(SELECT 1 FROM events e WHERE e.attempt=a.id AND e.kind='evidence_unknown')
                  AND NOT EXISTS(SELECT 1 FROM events e WHERE e.attempt=a.id AND e.kind='readback_ack')))
           AND (? IS NULL OR a.id=?) AND (? IS NULL OR a.id>?) ORDER BY a.id LIMIT ?""",
            (attempt, attempt, after, after, limit),
        ).fetchall()
        outcomes = {}
        claimed = []
        for row in rows:
            task = j.task_for(row)
            lo, hi = j.bounds(task)
            owner = j.page_owner(
                c, task.symbol, task.dataset, lo, hi, op=operation, original_task=row["id"]
            )
            if owner:
                outcomes[row["aid"]] = "owner_busy"
                j.event(c, operation, row["aid"], "repair_deferred", owner=owner)
                continue
            c.execute(
                "INSERT INTO local_pages VALUES(?,?,?,?,?,?)",
                (operation, row["aid"], task.symbol, task.dataset, lo, hi),
            )
            claimed.append((row["aid"], row["op"]))
    for aid, original in claimed:
        try:
            with claim_handle(ctx, original), writer_lock(ctx):
                if not (ctx.raw / "v2" / aid).is_dir():
                    result = "no_finalized_handoff"
                elif readback:
                    with j.connection(ctx.db) as check:
                        landed = check.execute(
                            "SELECT 1 FROM v2_capture_commits WHERE attempt=?", (aid,)
                        ).fetchone()
                    result = (
                        process(ctx, operation, aid, True, readback_only=True)
                        if landed
                        else "uncertain_no_commit_marker"
                    )
                else:
                    result = process(ctx, operation, aid, True)
        except BlockingIOError:
            result = "owner_busy"
        outcomes[aid] = result
        with j.connection(ctx.ops, write=True) as c:
            j.event(c, operation, aid, "repair_checked", original=original, outcome=result)
    status = "complete" if all(v == "stored" for v in outcomes.values()) else "partial"
    finish(ctx, operation, status)
    return dict(
        status=status, outcomes=outcomes, refetches=0, cursor=rows[-1][0] if rows else after
    )
