"""Controlled collection windows. All production writes require a separately sealed operator plan."""

from contextlib import closing
from dataclasses import replace
from pathlib import Path
import json
import shutil
import time
from types import SimpleNamespace

from ..gaps import reconcile_targets
from ..locking import pipeline_lock
from . import journal as j, manifest_slot as m, one_slot
from .binding_gates import assert_canary_closed, clearance, quiescent, restore_incident, saved_restriction, verify_canary
from .bound_window import GROWTH, RESERVE, SCHEMA, Window, backup, enrollment, file_hash
from .engine import repair as repair_saved, run
from .manifest import Roster, packed
from .manifest_readback import project, publication, publish, readonly
from .model import utc_ms
from .storage_budget import Budget, StorageStop
from .writer import writer_lock


def ops_path(deployment):
    return deployment.root / "data/state/dispatch.sqlite3"


def verified(deployment, plan, seal):
    if plan.seal != seal or plan.environment != deployment.environment:
        raise ValueError("Window seal or environment mismatch")
    if m.source_identity() != (plan.commit, plan.tree):
        raise ValueError("Source commit, tree or clean checkout differs")


def load(deployment, identity, seal, *, require_revision=True):
    with closing(readonly(ops_path(deployment))) as c:
        row = c.execute("SELECT * FROM bound_windows WHERE id=?", (identity,)).fetchone()
    if not row or row["root"] != str(deployment.root) or row["seal"] != seal:
        raise ValueError("Unknown window, seal or root")
    plan = Window(**json.loads(row["plan"])["parameters"])
    if require_revision:
        verified(deployment, plan, seal)
    if plan.seal != seal or plan.environment != deployment.environment or row["plan"] != packed(plan.document):
        raise ValueError("Saved window document differs")
    return plan, row


def prior_single(ops, plan):
    if plan.slots == 1:
        return
    with closing(readonly(ops)) as c:
        rows = c.execute("SELECT w.plan,w.state,s.state outcome,s.publication FROM bound_windows w "
                         "JOIN bound_schedule s ON s.window_id=w.id WHERE w.id=?", (plan.prior_window,)).fetchall()
        if len(rows) != 1 or rows[0]["state"] != "closed" or rows[0]["outcome"] != "finished":
            raise ValueError("A completed, closed single 20-contract window is required")
        doc = publication(ops.parents[2], rows[0]["publication"])
        if (doc["environment"] != plan.environment or doc["commit"] != plan.commit or doc["tree"] != plan.tree
                or not doc["full_coverage"] or doc["consumer_ready_count"] != 1000):
            raise ValueError("The prior 20-contract evidence does not qualify this release")


def prepare(deployment, plan, seal, destination, *, now=utc_ms):
    """Back up before any catalog change. An interrupted setup can never dispatch."""
    verified(deployment, plan, seal)
    root, ops = deployment.root, ops_path(deployment)
    db = one_slot.db_file(root)
    with pipeline_lock(db), writer_lock(SimpleNamespace(ops=ops)):
        jobs = deployment.jobs()
        if not one_slot.marker(root).is_file() or now() >= plan.first_ms:
            raise ValueError("Preparation needs the regular pause and a future window")
        incident = one_slot.incident(root)
        prior = incident.read_bytes()
        if file_hash(incident) != plan.incident_sha256 or not saved_restriction(incident):
            raise ValueError("Reviewed saved suspension differs")
        verify_canary(root, plan)
        prior_single(ops, plan)
        with closing(readonly(ops)) as side:
            quiescent(side)
            if side.execute("SELECT 1 FROM sqlite_schema WHERE name='bound_windows'").fetchone():
                if side.execute("SELECT 1 FROM bound_windows WHERE state!='closed' OR id=?", (plan.identity,)).fetchone():
                    raise ValueError("Window already exists or another window has not closed")
            if side.execute("SELECT stop FROM config").fetchone()[0] or (ops.parent / "evidence-stop").exists():
                raise ValueError("Unresolved Engine V2 stop")
        with closing(readonly(db)) as c:
            if (c.execute("PRAGMA user_version").fetchone()[0] != 4 or
                    c.execute("SELECT version FROM collection_schema_version").fetchone()[0] != 2):
                raise ValueError("Unsupported canonical schema")
        destination = Path(destination)
        if plan.environment == "production" and destination.name != "before":
            raise ValueError("use the approved private operation backup directory 'before'")
        receipt = backup(root, destination, jobs)
        evidence = [str(destination.parent), str(destination)] if destination.name == "before" else None
        meter = Budget.create(root, "window-"+plan.identity, RESERVE, GROWTH, evidence=evidence)
        with j.connection(ops) as c:
            c.executescript("BEGIN IMMEDIATE;" + m.SCHEMA + SCHEMA + "COMMIT;")
        with j.connection(ops, write=True) as c:
            c.execute("INSERT INTO bound_windows VALUES(?,?,?,?,?,?,?,'preparing')",
                      (plan.identity, seal, packed(plan.document), str(root), prior, packed(receipt),
                       meter.header["volume_start"]))
            c.executemany("INSERT INTO bound_schedule(window_id,token,slot_ms,state) VALUES(?,?,?,'waiting')",
                          [(plan.identity, plan.base_slot(at).token, at) for at in plan.times])
        first = plan.slot(plan.first_ms)
        with j.connection(db, write=True) as c:
            enrolled = enrollment(c, root, first)
        ctx = m.context(root, first, deployment.port, now=now, hook=lambda *_: None, deployment=deployment)
        j.initialize(ctx)
        meter.check("registration_committed")
        if now() >= plan.first_ms:
            raise ValueError("Preparation finished after the start of the approved window")
        with j.connection(ops, write=True) as c:
            c.execute("UPDATE bound_windows SET state='prepared' WHERE id=? AND state='preparing'", (plan.identity,))
            j.event(c, plan.identity, None, "bound_prepared", enrolled=enrolled, backup=receipt)
    return dict(state="prepared", registered=enrolled, backup=receipt, seal=seal)


def verify_safeguards(deployment, row, *, all_backup_bytes=False):
    receipt = json.loads(row["backup"])
    directory = Path(receipt["path"])
    manifest = directory / "SHA256.json"
    if file_hash(manifest) != receipt["manifest_sha256"] or json.loads(manifest.read_bytes()) != receipt["files"]:
        raise ValueError("Backup manifest changed")
    for name, expected in receipt["files"].items():
        item = directory / name
        if not item.is_file() or (all_backup_bytes and file_hash(item) != expected):
            raise ValueError("Required backup evidence missing or changed: " + name)
    for path in deployment.jobs():
        if file_hash(path) != receipt["files"].get(path.name):
            raise ValueError("Legacy scheduler definition changed: " + path.name)


def control(deployment, identity, seal, action, *, now=utc_ms):
    plan, row = load(deployment, identity, seal, require_revision=action == "enable")
    ops, root = ops_path(deployment), deployment.root
    if action == "pause":
        with j.connection(ops, write=True) as c:
            c.execute("UPDATE bound_windows SET state='paused' WHERE id=? AND state IN ('ready','prepared')", (identity,))
            j.event(c, identity, None, "bound_pause_requested")
        return status(deployment, identity, seal)
    if action == "enable":
        # Checking a large backup takes time. A pause arriving during those checks wins.
        with j.connection(ops, write=True) as c:
            j.event(c, identity, None, "bound_enable_review")
            review_seq = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        with pipeline_lock(one_slot.db_file(root)):
            verify_safeguards(deployment, row, all_backup_bytes=True)
            assert_canary_closed(root)
            clearance(root, row["prior"])
            Budget.open(root, "window-"+identity, RESERVE, GROWTH).check("enable")
            with j.connection(ops, write=True) as c:
                quiescent(c)
                if c.execute("SELECT 1 FROM events WHERE op=? AND seq>? AND kind='bound_pause_requested'",
                             (identity, review_seq)).fetchone():
                    raise ValueError("A newer pause cancelled this enable")
                if (now() >= plan.times[-1] + 135000 or (ops.parent / "evidence-stop").exists()
                        or c.execute("SELECT stop FROM config").fetchone()[0]
                        or c.execute("SELECT 1 FROM manifest_slots WHERE state IN ('claimed','unresolved')").fetchone()):
                    raise ValueError("Expired window or an unresolved stop/claim")
                if not c.execute("UPDATE bound_windows SET state='ready' WHERE id=? AND state IN ('prepared','paused')",
                                 (identity,)).rowcount:
                    raise ValueError("Window cannot be enabled in this state")
                j.event(c, identity, None, "bound_enabled", at_ms=now())
        return {"state": "ready"}
    if action != "close":
        raise ValueError("Unknown window action")
    with j.connection(ops, write=True) as c:
        c.execute("UPDATE bound_windows SET state='closing' WHERE id=? AND state!='closed'", (identity,))
    if row["state"] == "closed":
        return {"state": "closed"}
    # A still-draining writer owns this lock. Closing first blocks all further admissions.
    with pipeline_lock(one_slot.db_file(root)), writer_lock(SimpleNamespace(ops=ops)):
        outcome = restore_incident(root, row["prior"])
        with j.connection(ops, write=True) as c:
            enabled = c.execute("SELECT 1 FROM events WHERE op=? AND kind='bound_enabled'", (identity,)).fetchone()
            c.execute("UPDATE bound_schedule SET state=CASE WHEN ? AND slot_ms<=? THEN 'missed' ELSE 'cancelled' END "
                      "WHERE window_id=? AND state='waiting'", (bool(enabled), now(), identity))
            c.execute("UPDATE bound_windows SET state='closed' WHERE id=?", (identity,))
            j.event(c, identity, None, "bound_closed", incident=outcome)
    return {"state": "closed", "incident": outcome}


def settle(ops, slot, state, detail, at, revision=None):
    with j.connection(ops, write=True) as c:
        c.execute("UPDATE bound_schedule SET state=?,ended_ms=?,detail=?,publication=? WHERE token=?",
                  (state, at, packed(detail), revision, slot.token))
        c.execute("UPDATE manifest_slots SET state=?,result=? WHERE token=?",
                  (state, packed(detail), slot.token))
        if state != "finished":
            c.execute("UPDATE bound_windows SET state='paused' WHERE id=? AND state='ready'", (slot.window_id,))
        j.event(c, slot.token, None, "bound_settled", state=state, publication=revision)


def tick(deployment, identity, seal, *, now=utc_ms, hook=lambda *_: None):
    plan, saved_window = load(deployment, identity, seal)
    ops, root = ops_path(deployment), deployment.root
    observed = now()
    due = [at for at in plan.times if at <= observed < at + 135000]
    with j.connection(ops, write=True) as c:
        state = c.execute("SELECT state FROM bound_windows WHERE id=?", (identity,)).fetchone()[0]
        if state != "ready":
            if state == "paused" and due:
                c.execute("UPDATE bound_schedule SET state='paused_skip',observed_ms=? WHERE window_id=? "
                          "AND slot_ms=? AND state='waiting' AND EXISTS(SELECT 1 FROM events WHERE op=? "
                          "AND kind='bound_enabled')", (observed, identity, due[0], identity))
            return {"state": state, "new_dispatch": False}
        c.execute("UPDATE bound_schedule SET state='missed' WHERE window_id=? AND state='waiting' "
                  "AND slot_ms+135000<=?", (identity, observed))
        if not due:
            return {"state": "outside_window", "new_dispatch": False}
        slot = plan.slot(due[0])
        current = c.execute("SELECT state FROM bound_schedule WHERE token=?", (slot.token,)).fetchone()[0]
        if current != "waiting":
            return {"state": current, "new_dispatch": False}
        if c.execute("SELECT 1 FROM manifest_slots WHERE state IN ('prepared','claimed','unresolved')").fetchone():
            c.execute("UPDATE bound_windows SET state='paused' WHERE id=?", (identity,))
            return {"state": "previous_claim_requires_review", "new_dispatch": False}
        c.execute("INSERT INTO manifest_slots VALUES(?,?,?,?,?,'claimed',?,NULL)",
                  (slot.token, slot.utc_ms, slot.seal, packed(slot.document), str(root), shutil.disk_usage(root).free))
        c.execute("UPDATE bound_schedule SET state='claimed',observed_ms=? WHERE token=?", (observed, slot.token))
        j.event(c, slot.token, None, "bound_claimed", intended_ms=slot.utc_ms, observed_ms=observed,
                invocation="calendar entrypoint", firing_token=None)
    hook("manifest_claimed", None, slot.token)
    deadline = time.monotonic() + (slot.utc_ms + 135000 - observed) / 1000
    lock = pipeline_lock(one_slot.db_file(root))
    try:
        lock.__enter__()
    except RuntimeError as exc:
        settle(ops, slot, "lock_busy", {"reason": str(exc)}, now())
        return {"state": "lock_busy", "new_dispatch": False}
    ctx = None
    try:
        meter = Budget.open(root, "window-"+identity, RESERVE, GROWTH)
        deployment = replace(deployment, meter=meter)
        verify_safeguards(deployment, saved_window)
        assert_canary_closed(root)
        with j.connection(ops) as c:
            quiescent(c)
            deployment.require_admission(c, slot, now(), deadline)
        ctx = m.context(root, slot, deployment.port, now=now, hook=hook, until=deadline, deployment=deployment)
        result = run(ctx, slot.token, slot.tasks)
        if not ctx.drained.is_set() or result["status"] == "pending_review":
            settle(ops, slot, "unresolved", result, now())
            return {"state": "unresolved", "new_dispatch": True}
        meter.check("writer_disposition")
        # Publish from durable source/owner evidence. A returned page can still omit targets.
        rev = publish(root, slot)
        doc = publication(root, rev)
        final = "finished" if result["status"] == "complete" and doc["full_coverage"] else "incomplete"
        sample = meter.check("publication_committed")
        detail = dict(engine=result, storage=sample, coverage=doc["counts"], consumer_ready=doc["consumer_ready_count"],
                      physical_starts=len(doc["wire"]), targets=doc["target_count"], actual_ms=now())
        settle(ops, slot, final, detail, now(), rev)
        reconcile_locked(deployment, plan, now())
        meter.check("reconciliation_committed")
        return dict(state=final, new_dispatch=True, publication=rev, **detail)
    except StorageStop as exc:
        detail = {"storage": exc.receipt}
        settle(ops, slot, "unresolved", detail, now())
        return dict(state="unresolved", new_dispatch=ctx is not None, **detail)
    except Exception as exc:
        settle(ops, slot, "unresolved", {"error": type(exc).__name__, "reason": str(exc)[:220]}, now())
        raise
    finally:
        # Even an exceptional engine exit must retain the collector lock until its workers exit.
        if ctx and ctx.workers_started.is_set() and not ctx.drained.is_set():
            ctx.drained.wait()
        lock.__exit__(None, None, None)


def reconcile_locked(deployment, plan, observed):
    ops = ops_path(deployment)
    with j.connection(ops) as c:
        if not c.execute("SELECT 1 FROM events WHERE op=? AND kind='bound_enabled'", (plan.identity,)).fetchone():
            return 0
        rows = c.execute("SELECT slot_ms FROM bound_schedule WHERE window_id=? AND slot_ms<=? "
                         "AND state NOT IN ('waiting','cancelled')", (plan.identity, observed)).fetchall()
    by_stream = {"oi": set(), "klines": set()}
    for row in rows:
        slot = plan.base_slot(row[0])
        for ds, ends in by_stream.items():
            ends.update(slot.ends(ds))
    with j.connection(one_slot.db_file(deployment.root), write=True) as c:
        for member in Roster.reviewed(20).entries:
            for ds, ends in by_stream.items():
                if ends:
                    # With no observed invocation there is no collection run to attribute a gap to.
                    reconcile_targets(c, member.symbol, ds, sorted(ends), observed, None, observed)
    return sum(len(values) for values in by_stream.values()) * 20


def reconcile(deployment, identity, seal, *, now=utc_ms):
    plan, _ = load(deployment, identity, seal)
    observed = now()
    with pipeline_lock(one_slot.db_file(deployment.root)):
        with j.connection(ops_path(deployment), write=True) as c:
            c.execute("UPDATE bound_schedule SET state='missed' WHERE window_id=? AND state='waiting' "
                      "AND slot_ms+135000<=? AND EXISTS(SELECT 1 FROM events WHERE op=? AND kind='bound_enabled')",
                      (identity, observed, identity))
        return {"targets_checked": reconcile_locked(deployment, plan, observed), "refetches": 0}


def local_repair(deployment, identity, seal, token, attempt, *, now=utc_ms):
    plan, _ = load(deployment, identity, seal)
    root, ops = deployment.root, ops_path(deployment)
    with pipeline_lock(one_slot.db_file(root)), j.connection(ops) as c:
        row = c.execute("SELECT s.slot_ms,a.state FROM bound_schedule s JOIN tasks t ON t.op=s.token "
                        "JOIN attempts a ON a.task=t.id WHERE s.window_id=? AND s.token=? AND a.id=?",
                        (identity, token, attempt)).fetchone()
        if not row or row["state"] not in ("captured", "commit_unconfirmed", "write_failed"):
            raise ValueError("Expected a reviewed preserved or unacknowledged attempt belonging to this window")
        slot = plan.slot(row["slot_ms"])
        ctx = m.context(root, slot, deployment.port, now=now, hook=lambda *_: None, deployment=deployment)
        result = repair_saved(ctx, "local-review-" + attempt, attempt=attempt, limit=1,
                              readback=row["state"] == "commit_unconfirmed")
        if result.get("refetches") != 0:
            raise RuntimeError("Unexpected local repair result")
        rev = publish(root, slot)
        with j.connection(ops, write=True) as saved:
            j.event(saved, token, attempt, "bound_repair_publication", revision=rev)
        return dict(result, publication=rev)


def status(deployment, identity, seal):
    _, row = load(deployment, identity, seal, require_revision=False)
    with closing(readonly(ops_path(deployment))) as c:
        schedule = [dict(r) for r in c.execute(
            "SELECT token,slot_ms,state,observed_ms,ended_ms,detail,publication FROM bound_schedule "
            "WHERE window_id=? ORDER BY slot_ms", (identity,))]
        for item in schedule:
            item["detail"] = json.loads(item["detail"]) if item["detail"] else None
            item["latency_ms"] = item["observed_ms"] - item["slot_ms"] if item["observed_ms"] is not None else None
            item["overdue_claim"] = item["state"] == "claimed" and utc_ms() >= item["slot_ms"] + 165000
        starts, size = c.execute("SELECT count(*),coalesce(sum(reserved_bytes),0) FROM manifest_wires "
                                 "JOIN bound_schedule USING(token) WHERE window_id=?", (identity,)).fetchone()
        outcomes = dict(c.execute("SELECT coalesce(CAST(json_extract(e.detail,'$.status') AS TEXT),'unknown'),count(*) "
                                  "FROM events e JOIN bound_schedule s ON e.op=s.token WHERE s.window_id=? "
                                  "AND e.kind='http_account' GROUP BY 1", (identity,)))
        measured = c.execute("SELECT coalesce(sum(json_extract(e.detail,'$.entity_bytes')),0) FROM events e "
                             "JOIN bound_schedule s ON e.op=s.token WHERE s.window_id=? AND e.kind='http_account'",
                             (identity,)).fetchone()[0]
    return dict(window=identity, seal=seal, state=row["state"], schedule=schedule, physical_starts=starts,
                finalized_transport_status_counts=outcomes, accounted_entity_bytes=measured,
                reserved_entity_bytes=size, backup=json.loads(row["backup"]))
