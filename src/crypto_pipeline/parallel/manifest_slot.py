"""One-use, revision-bound manifest dispatch. Only a guarded laboratory can enter."""

from contextlib import ExitStack, closing
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import threading
import time

from .. import access_breaker
from ..locking import pipeline_lock
from . import journal as j
from .engine import run
from .http_adapter import Transport
from .manifest import METADATA, Slot, packed
from .model import Context, Instrument, Limits, utc_ms
from .writer import strict_json

SCHEMA = """
CREATE TABLE IF NOT EXISTS manifest_slots(
 token TEXT PRIMARY KEY, slot_ms INTEGER UNIQUE NOT NULL, seal TEXT NOT NULL, document TEXT NOT NULL,
 root TEXT NOT NULL, state TEXT NOT NULL, free_bytes INTEGER NOT NULL, result TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS manifest_unsettled ON manifest_slots((1))
 WHERE state IN ('prepared','claimed','unresolved');
CREATE TABLE IF NOT EXISTS manifest_wires(
 token TEXT NOT NULL REFERENCES manifest_slots(token), attempt TEXT UNIQUE NOT NULL,
 symbol TEXT NOT NULL, dataset TEXT NOT NULL, path TEXT NOT NULL, reserved_bytes INTEGER NOT NULL,
 started_ms INTEGER NOT NULL, UNIQUE(token,symbol,dataset));
"""


def source_identity():
    repo = str(Path(__file__).resolve().parents[3])
    git = ["/usr/bin/git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", repo]
    if subprocess.check_output(git + ["status", "--porcelain=v1", "--ignore-submodules=all"]):
        raise ValueError("A clean revision is required")
    commit, tree = subprocess.check_output(git + ["rev-parse", "HEAD", "HEAD^{tree}"],
                                           text=True).splitlines()
    return commit, tree


def workspace(root, slot):
    root = Path(root).resolve(strict=True)
    outer = Path(os.environ.get("ENGINE_LAB_ROOT", "/nonexistent")).resolve()
    if (os.environ.get("ENGINE_LAB_GUARDED") != "1" or not (outer / ".engine-lab").is_file()
            or not root.is_relative_to(outer) or not (root / ".manifest-rehearsal").is_file()):
        raise ValueError("Explicit isolated manifest rehearsal required")
    for path in ("data/db/market_data.sqlite3", "data/state", "data/raw"):
        if not (root / path).resolve().is_relative_to(root):
            raise ValueError("Operational path escapes the rehearsal")
    if source_identity() != (slot.commit, slot.tree):
        raise ValueError("Grant revision or tree mismatch")
    return root


def registered(db, slot, task=None):
    """Only an explicitly enrolled native contract and monitored dataset can be used."""
    starts = {}
    for member in slot.roster.entries:
        if task and task != METADATA and task.symbol != member.symbol:
            continue
        ref = db.execute(
            "SELECT exchange_id,base_asset_id,quote_asset_id,margin_asset_id,contract_type,status, "
            "price_tick,quantity_step,contract_size,underlying_multiplier "
            "FROM contracts WHERE symbol=?", (member.symbol,)
        ).fetchone()
        venue = slot.roster.venue
        spec = json.loads(member.specification_json)
        filters = {f["filterType"]: f for f in spec["filters"]}
        expected = (venue, *(venue + ":" + v for v in (member.base, member.quote, member.margin)),
                    "PERPETUAL", "TRADING", filters["PRICE_FILTER"]["tickSize"],
                    filters["LOT_SIZE"]["stepSize"], spec["contractSize"], None)
        if ref is None or tuple(ref) != expected:
            raise ValueError("Missing or mismatched explicit registration: " + member.symbol)
        windows = dict(db.execute(
            "SELECT dataset,start_ms FROM monitoring_windows WHERE exchange=? AND symbol=? AND interval='5m'",
            (venue, member.symbol),
        ))
        if any(ds not in windows or slot.ends(ds)[0] < windows[ds] for ds in ("oi", "klines")):
            raise ValueError("Page outside explicit monitoring scope: " + member.symbol)
        starts[member.symbol] = min(windows.values())
    return starts


@dataclass(frozen=True)
class ManifestContext(Context):
    manifest_slot: Slot | None = None
    admission_until: float = 0
    drain_until: float = 0
    drained: threading.Event | None = None

    offline_collection = True

    def require_registered(self, db, task):
        registered(db, self.manifest_slot, task)

    def validate_cache(self, cached):
        path = self.root / cached["file_path"]
        body = path.read_bytes()
        if hashlib.sha256(body).hexdigest() != cached["sha256"]:
            raise ValueError("Cache changed during qualification")
        self.manifest_slot.roster.validate_metadata(strict_json(body)["symbols"])


def context(root, slot, port, *, now, hook, until=0, deployment=None):
    with closing(sqlite3.connect((root / "data/db/market_data.sqlite3").as_uri()+"?mode=ro",
                                 uri=True)) as c:
        c.execute("PRAGMA query_only=ON")
        c.execute("BEGIN")
        starts = registered(c, slot)
    b = slot.budgets
    limits = Limits(workers=1, slots=2, attempts=1, body_bytes=b["market_bytes"],
                    metadata_bytes=b["metadata_bytes"], ready_bytes=b["metadata_bytes"]+384*1024,
                    io_seconds=b["deadline_seconds"], admission_seconds=b["admission_seconds"],
                    task_seconds=b["admission_seconds"], drain_seconds=15,
                    max_tasks=b["market_calls"]+1)
    instruments = tuple(Instrument(m.symbol, m.base, m.quote, starts[m.symbol])
                        for m in slot.roster.entries)
    expected_host = deployment.host if deployment else "127.0.0.1"

    def account(aid, kind, **detail):
        with j.connection(ctx.ops, write=True) as c:
            if deployment and kind in ("before_connect", "http_start"):
                deployment.require_admission(c, slot, now(), until, stage=kind,
                                             attempt=aid if kind == "http_start" else None,
                                             reserve_bytes=detail["cap"])
            if kind in ("before_connect", "http_start"):
                attempt = c.execute("SELECT t.*,a.state AS admission FROM attempts a JOIN tasks t "
                                    "ON t.id=a.task WHERE a.id=?", (aid,)).fetchone()
                if not attempt or attempt["op"] != slot.token or attempt["admission"] != "admitted":
                    raise ValueError("Physical start lacks matching admission")
                task = j.task_for(attempt)
                grant = c.execute("SELECT * FROM manifest_slots WHERE token=?", (slot.token,)).fetchone()
                if (not grant or grant["seal"] != slot.seal or grant["state"] != "claimed"
                        or detail["path"] != slot.route(task) or detail["host"] != expected_host
                        or detail["cap"] != limits.response_bytes(task.dataset)):
                    raise ValueError("Physical start outside sealed grant")
                if (time.monotonic() >= until or now() >= slot.utc_ms+b["admission_seconds"]*1000
                        or ctx.stop_signal.is_set() or (ctx.ops.parent/"evidence-stop").exists()
                        or not ctx.breaker.is_file() or access_breaker.read(ctx.breaker)["suspended"]):
                    raise RuntimeError("Physical start withheld")
                if deployment is None:  # The standalone rehearsal keeps its original contract.
                    free = shutil.disk_usage(root).free
                    if (free < b["free_reserve_bytes"]+b["incremental_disk_bytes"] or
                            grant["free_bytes"]-free >= b["incremental_disk_bytes"]):
                        j.alarm(ctx, "manifest disk budget")
                        raise RuntimeError("Physical start withheld by storage budget")
                if kind == "http_start":
                    c.execute("INSERT INTO manifest_wires VALUES(?,?,?,?,?,?,?)",
                              (slot.token, aid, task.symbol, task.dataset, detail["path"], detail["cap"], utc_ms()))
                    calls, total = c.execute("SELECT count(*),sum(reserved_bytes) FROM manifest_wires "
                                             "WHERE token=?", (slot.token,)).fetchone()
                    if calls > b["market_calls"]+1 or total > b["collection_bytes"]:
                        raise ValueError("Manifest request budget exceeded")
                    if deployment:
                        deployment.check_totals(c, slot)
            j.event(c, slot.token, aid, kind, **detail)
    cls = deployment.context_type if deployment else ManifestContext
    transport = deployment.transport(account, slot) if deployment else Transport(account, port, slot)
    ctx = cls(root, instruments, transport, limits, now=now, hook=hook, manifest_slot=slot,
              admission_until=until, drain_until=until+limits.drain_seconds, drained=threading.Event())
    return ctx


def prepare(root, slot, *, now=utc_ms):
    """Seal one lab slot. The fixture builder enrolls instruments separately."""
    root = workspace(root, slot)
    if now() >= slot.utc_ms:
        raise ValueError("A manifest grant must precede its UTC slot")
    ctx = context(root, slot, 1, now=now, hook=lambda *_: None)
    if not ctx.breaker.is_file() or access_breaker.read(ctx.breaker)["suspended"]:
        raise ValueError("Lab access gate is suspended or unavailable")
    free = shutil.disk_usage(root).free
    if free < slot.budgets["free_reserve_bytes"]+slot.budgets["incremental_disk_bytes"]:
        raise ValueError("Insufficient post-backup disk reserve")
    with pipeline_lock(ctx.db):
        j.initialize(ctx)
        with j.connection(ctx.ops) as c:
            c.executescript(SCHEMA)
        with j.connection(ctx.ops, write=True) as c:
            prior = c.execute("SELECT * FROM manifest_slots WHERE token=?", (slot.token,)).fetchone()
            if prior:
                if prior["seal"] != slot.seal or prior["root"] != str(root):
                    raise ValueError("Conflicting manifest token")
                return prior["state"]
            c.execute("INSERT INTO manifest_slots VALUES(?,?,?,?,?,'prepared',?,NULL)",
                      (slot.token, slot.utc_ms, slot.seal, packed(slot.document), str(root), free))
    return "prepared"


def inspect_slot(root, slot, *, now=utc_ms):
    """Report an overdue claim without settling it or permitting another dispatch."""
    root = workspace(root, slot)
    path = (root / "data/state/dispatch.sqlite3").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(path, uri=True, timeout=1)) as db:
        db.execute("PRAGMA query_only=ON")
        row = db.execute("SELECT seal,state FROM manifest_slots WHERE token=?", (slot.token,)).fetchone()
        if row is None or row[0] != slot.seal:
            raise ValueError("Unknown or mismatched manifest grant")
        starts = db.execute("SELECT count(*) FROM manifest_wires WHERE token=?", (slot.token,)).fetchone()[0]
    deadline = slot.utc_ms + slot.budgets["inspect_seconds"] * 1000
    observed = now()
    return dict(state=row[1], reserved_starts=starts, inspected_ms=observed, report_by_ms=deadline,
                review_required=row[1] == "unresolved" or (row[1] == "claimed" and observed >= deadline))


def dispatch(root, slot, *, loopback_port, now=utc_ms, hook=lambda *_: None):
    root = workspace(root, slot)
    launched = now()
    until = time.monotonic()+(slot.utc_ms+slot.budgets["admission_seconds"]*1000-launched)/1000
    ctx = context(root, slot, loopback_port, now=now, hook=hook, until=until)
    with j.connection(ctx.ops, write=True) as c:
        grant = c.execute("SELECT * FROM manifest_slots WHERE token=?", (slot.token,)).fetchone()
        if (not grant or grant["seal"] != slot.seal or grant["document"] != packed(slot.document)
                or grant["root"] != str(root)):
            raise ValueError("Unknown or mismatched manifest grant")
        if grant["state"] != "prepared":
            return {"state":grant["state"], "new_dispatch":False}
        if not slot.utc_ms <= launched < slot.utc_ms+slot.budgets["admission_seconds"]*1000:
            if launched >= slot.utc_ms:
                c.execute("UPDATE manifest_slots SET state='expired' WHERE token=?", (slot.token,))
            return {"state":"outside_window", "new_dispatch":False}
        c.execute("UPDATE manifest_slots SET state='claimed' WHERE token=?", (slot.token,))
    hook("manifest_claimed", None, slot.token)
    held = ExitStack()
    try:
        try:
            held.enter_context(pipeline_lock(ctx.db))
        except RuntimeError:
            result = {"state":"lock_busy", "new_dispatch":False}
        else:
            try:
                result = run(ctx, slot.token, slot.tasks)
            except Exception as exc:
                with j.connection(ctx.ops, write=True) as c:
                    c.execute("UPDATE manifest_slots SET state='unresolved',result=? WHERE token=?",
                              (packed({"reason": type(exc).__name__, "detail": str(exc)[:180]}), slot.token))
                raise
            state = {"complete":"finished", "partial":"partial"}.get(result["status"], "unresolved")
            result.update(state=state, new_dispatch=True)
            free_after = shutil.disk_usage(root).free
            result["free_after_bytes"] = free_after
            if (free_after < slot.budgets["free_reserve_bytes"] or
                    grant["free_bytes"]-free_after >= slot.budgets["incremental_disk_bytes"]):
                result.update(state="unresolved", disk_stop=True)
                j.alarm(ctx, "post-drain storage budget")
            if not ctx.drained.is_set():
                # Preserve the stable collection lock while a slow writer is still settling.
                owner = held.pop_all()
                def release():
                    ctx.drained.wait()
                    owner.close()
                threading.Thread(target=release, daemon=True).start()
        with j.connection(ctx.ops, write=True) as c:
            c.execute("UPDATE manifest_slots SET state=?,result=? WHERE token=?",
                      (result["state"], packed(result), slot.token))
        return result
    finally:
        held.close()
