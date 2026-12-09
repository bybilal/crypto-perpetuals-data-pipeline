"""A serial, resumable historical grant. Each invocation executes at most one eight-page batch."""
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import time

from .. import access_breaker
from ..locking import pipeline_lock
from ..gaps import STREAMS
from ..normalization import normalize_oi, normalize_kline
from ..storage.records import COLUMNS
from . import journal as j
from .bound_window import checked_installation_paths, checked_root
from .capture import fetch, finalized
from .engine import finish
from .historical_plan import (BATCH_BYTES, BATCH_PAGES, FREE_RESERVE, PAGE_BYTES, RETENTION,
                              TOTAL_BYTES, Grant, registration)
from .http_adapter import HOST, Transport
from .manifest import packed
from .manifest_readback import readonly
from .model import Context, Instrument, Limits, utc_ms
from .storage_budget import Budget, StorageStop, receipt_path
from .writer import process, strict_json, validate, verify_marker, writer_lock

SCHEMA = """
CREATE TABLE IF NOT EXISTS historical_grants(
 token TEXT PRIMARY KEY, seal TEXT UNIQUE NOT NULL, document TEXT NOT NULL,
 state TEXT NOT NULL, next_page INTEGER NOT NULL DEFAULT 0, reason TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS one_historical_grant ON historical_grants((1)) WHERE state NOT IN ('complete','settled');
CREATE TABLE IF NOT EXISTS historical_pages(
 token TEXT NOT NULL REFERENCES historical_grants(token), n INTEGER NOT NULL,
 op TEXT NOT NULL UNIQUE, wire TEXT UNIQUE REFERENCES attempts(id), wire_ms INTEGER,
 reserved_bytes INTEGER, entity_bytes INTEGER, status INTEGER, outcome TEXT, report TEXT,
 PRIMARY KEY(token,n));
"""


class RecoveryStop(RuntimeError):
    pass


def _root(root, production, installed):
    if not production:
        return checked_root(root, "binding-rehearsal")
    if (root != root.resolve(strict=True) or root != installed
            or os.environ.get("ENGINE_LAB_GUARDED") == "1"):
        raise ValueError("Historical production requires the verified installed root")
    return checked_installation_paths(root)


@dataclass(frozen=True)
class HistoricalContext(Context):
    production: bool = False
    installed_root: Path | None = None
    canonical_registry = True
    requires_page_readback = True

    def __post_init__(self):
        if self.production:
            _root(self.root, True, self.installed_root)
        else:
            super().__post_init__()
            checked_root(self.root, "binding-rehearsal")

    @property
    def offline_collection(self):
        return not self.production


class HistoricalTLS(Transport):
    def __post_init__(self):
        if not isinstance(self.scope, Grant) or self.scope.environment != "production" or self.loopback_port is not None:
            raise ValueError("Historical production transport requires the fixed TLS route")


def _registry(db, grant):
    instruments = {}
    for stream in grant.streams:
        reg = registration(db, grant.roster, stream.symbol, stream.dataset)
        if reg != (stream.monitoring_start, stream.metadata_source, stream.specification_hash):
            raise RecoveryStop("Native identity or monitoring start changed")
        native = next(m for m in grant.roster.entries if m.symbol == stream.symbol)
        previous = instruments.get(stream.symbol)
        start = min(previous.start, reg[0]) if previous else reg[0]
        instruments[stream.symbol] = Instrument(stream.symbol, native.base, native.quote, start)
    return tuple(instruments.values())


def _meter(root, key, cap):
    # Both meters require the independent 4 GiB reserve plus 1 GiB free for recovery.
    reserve = FREE_RESERVE + TOTAL_BYTES - cap
    if receipt_path(root, key).exists():
        return Budget.open(root, key, reserve, cap)
    return Budget.create(root, key, reserve, cap)


def _recheck(ctx, plan, page, deadline):
    if (not plan.opens <= ctx.now() < plan.expires or time.monotonic() >= deadline
            or ctx.stop_signal.is_set() or (ctx.ops.parent / "evidence-stop").exists()
            or not ctx.breaker.is_file() or access_breaker.read(ctx.breaker)["suspended"]):
        raise RecoveryStop("Grant closed, expired, suspended or cancelled")
    if page.dataset == "oi" and page.first < ctx.now() - RETENTION:
        raise RecoveryStop("OI page crossed the conservative retention boundary")


def _receipt(ctx, grant, page, op, aid):
    receipt, path, data = finalized(ctx, aid)
    transport = receipt.get("transport", {})
    source = receipt.get("manifest", {})
    if (receipt["operation"] != op or receipt["status"] != 200 or not receipt["complete"]
            or transport.get("verified") != "complete" or transport.get("request_path") != page.path
            or transport.get("entity_bytes") != len(data) or source.get("seal") != grant.seal
            or source.get("environment") != grant.environment or source.get("sha256") != grant.roster.file_hash):
        raise RecoveryStop("Capture differs from sealed source or route")
    with j.connection(ctx.ops) as db:
        event = db.execute("SELECT detail FROM events WHERE op=? AND attempt=? AND kind='body_validated'", (op, aid)).fetchall()
    if len(event) != 1 or json.loads(event[0][0]).get("sha256") != receipt["sha256"]:
        raise RecoveryStop("Finalized bytes differ from original transport verification")
    members, n = validate(page.task, receipt, data)
    if n > page.count or any(m[3] not in ("valid", "duplicate_in_capture") for m in members):
        raise RecoveryStop("Invalid historical response membership")
    return receipt, path, members


def _existing_owners(ctx, page):
    table = STREAMS[page.dataset]
    normalize = normalize_oi if page.dataset == "oi" else normalize_kline
    with closing(readonly(ctx.db)) as db:
        rows = list(db.execute(f"""SELECT o.*,r.file_path,r.sha256 FROM {table} o JOIN raw_files r
            ON r.id=o.raw_file_id AND r.symbol=o.symbol AND r.dataset=? AND r.interval='5m'
            WHERE o.symbol=? AND o.bucket_end_ms BETWEEN ? AND ?""",
            (page.dataset, page.symbol, page.first, page.task.targets[-1])))
    if len(rows) != page.count:
        raise RecoveryStop("Previously present targets lack canonical owners")
    sources = {}
    for row in rows:
        identity = row["raw_file_id"]
        if identity not in sources:
            path = ctx.root / row["file_path"]
            if path.resolve() != path or not path.is_relative_to(ctx.raw) or path.stat().st_size > 4 * 1024**2:
                raise RecoveryStop("Invalid existing source location or size")
            data = path.read_bytes()
            if hashlib.sha256(data).hexdigest() != row["sha256"]:
                raise RecoveryStop("Existing canonical owner digest differs")
            acceptable = set()
            for item in strict_json(data):
                try:
                    native = normalize(item, page.symbol)
                except (ValueError, KeyError, TypeError, ArithmeticError, IndexError):
                    continue
                acceptable.add(tuple(native[k] for k in COLUMNS[table]))
            sources[identity] = acceptable
        if tuple(row[k] for k in COLUMNS[table]) not in sources[identity]:
            raise RecoveryStop("Existing owner does not contain the accepted native values")


class Batch:
    def __init__(self, root, grant, *, port=None, authority=None, clock=utc_ms, hook=lambda * _: None):
        self.root, self.plan, self.clock, self.hook = Path(root), grant, clock, hook
        self.production = grant.environment == "production"

        if self.production:
            from .historical_access import Authority
            if port is not None or not isinstance(authority, Authority):
                raise ValueError("An independently pinned private production authority is required")
        elif authority is not None or (port is not None and (type(port) is not int or not 1 <= port <= 65535)):
            raise ValueError("Rehearsal requires a literal loopback peer")
        self.installed = authority.installed_root() if self.production else None
        _root(self.root, self.production, self.installed)
        self.port, self.authority = port, authority
        self.db = self.root / "data/db/market_data.sqlite3"
        self.ops = self.root / "data/state/dispatch.sqlite3"

    def run(self):
        if not self.production and self.port is None:
            raise ValueError("Literal-loopback transport required for network rehearsal")
        with pipeline_lock(self.db):
            if self.production:
                self.authority.verify(self.root, self.plan)
            with closing(readonly(self.db)) as db:
                instruments = _registry(db, self.plan)
            limits = Limits(workers=1, slots=2, attempts=1, body_bytes=PAGE_BYTES,
                          metadata_bytes=2097152, ready_bytes=2490368, io_seconds=12,
                          task_seconds=120, admission_seconds=120)
            adapter = (HistoricalTLS(self.account, None, self.plan) if self.production
                       else Transport(self.account, self.port, self.plan))
            ctx = HistoricalContext(self.root, instruments, adapter, limits, now=self.clock,
                                  hook=self.hook, production=self.production, installed_root=self.installed)
            with writer_lock(ctx):
                self.ctx = ctx
                return self._batch()

    def settle_copy(self, attempt):
        """Close a stopped rehearsal from its reviewed receipt. This path has no transport."""
        if self.production:
            raise RecoveryStop("Local settlement here requires an isolated copy")
        def forbidden(*_):
            raise RecoveryStop("Local settlement cannot open a network request")
        p = self.plan
        with pipeline_lock(self.db), closing(readonly(self.db)) as db:
            ctx = HistoricalContext(self.root, _registry(db, p), forbidden, now=self.clock)
            with writer_lock(ctx), j.connection(self.ops) as ledger:
                grant = ledger.execute("SELECT * FROM historical_grants WHERE token=?", (p.token,)).fetchone()
                if not grant or grant["seal"] != p.seal or grant["state"] != "stopped":
                    raise RecoveryStop("An exactly identified stopped grant is required")
                n = grant["next_page"]
                row = ledger.execute("""SELECT a.state FROM historical_pages h JOIN attempts a ON a.id=h.wire
                    WHERE h.token=? AND h.n=? AND h.wire=?""", (p.token, n, attempt)).fetchone()
                if not row or row["state"] not in ("write_failed", "commit_unconfirmed", "stored"):
                    raise RecoveryStop("Only an identified write or acknowledgement can be settled")
                self.ctx = ctx
                self.total = _meter(self.root, p.token, TOTAL_BYTES)
                self.batch = _meter(self.root, p.token + "-batch-" + str(n // BATCH_PAGES + 1), BATCH_BYTES)
                result = self._page(n)
                self.check("local_settlement_drained")
                with j.connection(self.ops, write=True) as out:
                    out.execute("UPDATE historical_pages SET outcome=?,report=? WHERE token=? AND n=?",
                                (result["outcome"], packed(result), p.token, n))
                    out.execute("UPDATE historical_grants SET state='settled',next_page=? WHERE token=?", (n + 1, p.token))
                    j.event(out, self.op, attempt, "closed_after_local_settlement", remaining_pages=len(p.pages) - n - 1)
                self.check("settlement_persisted")
                return result

    def _batch(self):
        p = self.plan
        with j.connection(self.ops) as db:
            if db.execute("SELECT 1 FROM sqlite_schema WHERE name='historical_grants'").fetchone():
                old = db.execute("SELECT * FROM historical_grants WHERE token=?", (p.token,)).fetchone()
                if old and (old["seal"] != p.seal or old["document"] != packed(p.document)):
                    raise RecoveryStop("Token bound to another grant")
                if old and old["state"] in ("complete", "settled"):
                    n = max(0, old["next_page"] - 1)
                    batch_key = p.token + "-batch-" + str(n // BATCH_PAGES + 1)
                    self.total = Budget.open(self.root, p.token, FREE_RESERVE, TOTAL_BYTES)
                    self.batch = Budget.open(self.root, batch_key, FREE_RESERVE + TOTAL_BYTES - BATCH_BYTES, BATCH_BYTES)
                    if any(m.last.get("stage") not in ("batch_persisted", "settlement_persisted")
                           for m in (self.total, self.batch)):
                        self.check("batch_persisted")
                    return {"state": old["state"], "next_page": old["next_page"], "processed":[]}
                if old and old["state"] == "stopped":
                    raise RecoveryStop(old["reason"])
        checkpoint = self.root / "CHECKPOINT.json"
        if not self.production and checkpoint.exists() and hashlib.sha256(checkpoint.read_bytes()).hexdigest() != p.source:
            raise RecoveryStop("Range belongs to another restored checkpoint")
        self.total = _meter(self.root, p.token, TOTAL_BYTES)
        self.total.check("batch_entry")
        # Existing stores share quota debits, breaker state, writer lock and admission policy.
        j.initialize(self.ctx)
        with j.connection(self.ops) as db:
            db.executescript(SCHEMA)
        with j.connection(self.ops, write=True) as db:
            row = db.execute("SELECT * FROM historical_grants WHERE token=?", (p.token,)).fetchone()
            if not row:
                db.execute("INSERT INTO historical_grants VALUES(?,?,?,'active',0,NULL)",
                           (p.token, p.seal, packed(p.document)))
                idx = 0
            else:
                if row["seal"] != p.seal or row["document"] != packed(p.document):
                    raise RecoveryStop("Token bound to another grant")
                if row["state"] == "stopped":
                    raise RecoveryStop(row["reason"])
                idx = row["next_page"]
                if row["state"] == "complete":
                    return {"state": "complete", "next_page": idx, "processed":[]}
        self.batch = _meter(self.root, p.token + "-batch-" + str(idx // BATCH_PAGES + 1), BATCH_BYTES)
        processed = []
        try:
            for n in range(idx, min(len(p.pages), (idx // BATCH_PAGES + 1) * BATCH_PAGES)):
                report = self._page(n)
                self.check("page_drained")
                with j.connection(self.ops, write=True) as db:
                    db.execute("UPDATE historical_pages SET outcome=?,report=? WHERE token=? AND n=?",
                               (report["outcome"], packed(report), p.token, n))
                    db.execute("UPDATE historical_grants SET next_page=? WHERE token=?", (n + 1, p.token))
                idx = n + 1
                processed.append(report)
            self.check("batch_drained")
            state = "complete" if idx == len(p.pages) else "active"
            with j.connection(self.ops, write=True) as db:
                db.execute("UPDATE historical_grants SET state=? WHERE token=?", (state, p.token))
            self.check("batch_persisted")
            return {"state": state, "next_page": idx, "processed": processed,
                    "batch_high_water":self.batch.last["high_water"], "aggregate_high_water":self.total.last["high_water"]}
        except Exception as error:
            # A durable stop outlives the caller. A hard process exit instead leaves evidence for _page.
            with j.connection(self.ops, write=True) as db:
                db.execute("UPDATE historical_grants SET state='stopped',reason=? WHERE token=?",
                           (str(error)[:300], p.token))
            try:
                self.check("stopped")
            except StorageStop:
                pass  # Both the operational stop and the independent storage refusal are durable.
            raise

    def check(self, stage, *, attempt=None, reserve=0):
        for meter in (self.total, self.batch):
            meter.check(stage, attempt=attempt, reserve_bytes=reserve)

    def account(self, aid, kind, **detail):
        op = self.op
        with j.connection(self.ops, write=True) as db:
            if kind in ("before_connect", "http_start"):
                _recheck(self.ctx, self.plan, self.page, self.deadline)
                row = db.execute("""SELECT t.*,a.state AS admission,g.state AS grant_state,g.next_page
                    FROM attempts a JOIN tasks t ON t.id=a.task JOIN historical_grants g ON g.token=?
                    WHERE a.id=? AND t.op=?""", (self.plan.token, aid, op)).fetchone()
                if (row is None or row["admission"] != "admitted" or row["grant_state"] != "active"
                        or row["next_page"] != self.index or j.task_for(row) != self.page.task
                        or detail["path"] != self.page.path or detail["cap"] != PAGE_BYTES
                        or detail["host"] != (HOST if self.production else "127.0.0.1")
                        or db.execute("SELECT stop FROM config").fetchone()[0]):
                    raise RecoveryStop("Physical request differs from admission")
                if self.production:
                    self.authority.check_access(self.root, self.plan)
                if kind == "http_start":
                    self.check(kind, attempt=aid, reserve=PAGE_BYTES)
                    count = db.execute("""UPDATE historical_pages SET wire=?,wire_ms=?,reserved_bytes=?
                        WHERE token=? AND n=? AND op=? AND wire IS NULL""",
                        (aid, self.clock(), PAGE_BYTES, self.plan.token, self.index, op)).rowcount
                    if count != 1:
                        raise RecoveryStop("Duplicate physical start")
            if kind == "rejected_body":
                staged = self.ctx.raw / "v2" / ("." + aid) / "body.json"
                try:
                    rejected = strict_json(staged.read_bytes())
                    if isinstance(rejected, list):
                        detail["returned_members"] = len(rejected)
                        # Retain the original provider bytes even when invalid for this grant.
                        receipt = {"complete": True, "symbol": self.page.symbol,
                                   "dataset":self.page.dataset, "market_as_of_ms":self.plan.as_of}
                        rejected_members, _ = validate(self.page.task, receipt, staged.read_bytes())
                        detail["member_reasons"] = dict(Counter(m[3] for m in rejected_members))
                except (ValueError, TypeError, KeyError):
                    pass  # A body without parseable members has an explicitly unknown count.
            if kind == "body_validated":
                with (self.ctx.raw / "v2" / ("." + aid) / "body.json").open("rb") as body:
                    detail["sha256"] = hashlib.file_digest(body, "sha256").hexdigest()
            if kind == "http_account":
                db.execute("UPDATE historical_pages SET entity_bytes=?,status=? WHERE wire=?",
                           (detail["entity_bytes"], detail["status"], aid))
            j.event(db, op, aid, kind, **detail)

    def _page(self, n):
        p = self.plan
        self.index, self.page, self.op = n, p.pages[n], p.token + "-p" + str(n + 1)
        ctx, page, op = self.ctx, self.page, self.op
        self.deadline = time.monotonic() + ctx.limits.task_seconds
        with j.connection(self.ops, write=True) as db:
            db.execute("INSERT OR IGNORE INTO historical_pages(token,n,op) VALUES(?,?,?)", (p.token, n, op))
        if self.production:
            with j.connection(self.ops) as db:
                last = db.execute("SELECT max(wire_ms) FROM historical_pages WHERE token=?", (p.token,)).fetchone()[0]
            if last is not None:
                delay = 8 - (self.clock() - last) / 1000
                if delay > 8:
                    raise RecoveryStop("Wire clock regressed")
                if delay > 0:
                    time.sleep(delay)
        with closing(readonly(self.db)) as db:
            stream = next(s for s in p.streams if (s.symbol, s.dataset) == (page.symbol, page.dataset))
            identity = registration(db, p.roster, page.symbol, page.dataset)
            if identity != (stream.monitoring_start, stream.metadata_source, stream.specification_hash):
                raise RecoveryStop("Registered stream changed since planning")
        self.check("page_entry", reserve=PAGE_BYTES)
        j.register(ctx, op, (page.task,), kind="recovery", scope=p.seal)
        with j.connection(self.ops) as db:
            original = db.execute("SELECT a.* FROM attempts a JOIN tasks t ON t.id=a.task WHERE t.op=?",
                                (op,)).fetchone()
        if original:
            aid = original["id"]
            if not (ctx.raw / "v2" / aid / "receipt.json").is_file():
                raise RecoveryStop("Uncertain interrupted request without a finalized capture; manual review")
        else:
            _recheck(ctx, p, page, self.deadline)
            admitted = j.admission(ctx, op, "range-serial", self.deadline)
            if not admitted:
                with j.connection(self.ops) as db:
                    state = db.execute("SELECT state FROM tasks WHERE op=?", (op,)).fetchone()[0]
                if state == "already_present":
                    _existing_owners(ctx, page)
                    finish(ctx, op, "complete")
                    return dict(outcome=state, targets=page.count, wire=0, inserted=0, unresolved=0)
                raise RecoveryStop("Admission withheld: " + state)
            aid, task = admitted
            self.hook("after_admission", task, aid)
            fetch(ctx, op, aid, task)
            with j.connection(self.ops) as db:
                actual = db.execute("SELECT state,code,reason FROM attempts WHERE id=?", (aid,)).fetchone()
            if actual["state"] != "captured":
                raise RecoveryStop(f"Request stopped: {tuple(actual)}")
        receipt, path, members = _receipt(ctx, p, page, op, aid)
        with j.connection(self.ops, write=True) as db:
            wire = db.execute("SELECT * FROM historical_pages WHERE op=?", (op,)).fetchone()
            if (wire["wire"] != aid or wire["entity_bytes"] not in (None, receipt["bytes"])
                    or wire["status"] not in (None, 200)):
                raise RecoveryStop("Capture and physical ledger disagree")
            if wire["entity_bytes"] is None:
                db.execute("UPDATE historical_pages SET entity_bytes=?,status=200 WHERE wire=?",
                           (receipt["bytes"], aid))
                j.event(db, op, aid, "account_from_finalized_receipt", bytes=receipt["bytes"])
        with j.connection(ctx.db) as db:
            marker = db.execute("SELECT * FROM v2_capture_commits WHERE attempt=?", (aid,)).fetchone()
            if marker:
                verify_marker(db, marker, page.task, path.relative_to(ctx.root).as_posix(), receipt, members)
        saved_only = bool(original and not marker)
        acknowledged = original is not None and original["ack"] is not None
        if acknowledged and (not marker or original["state"] != "stored"):
            raise RecoveryStop("Prior acknowledgement or ownership is contradictory")
        if saved_only:
            with j.connection(self.ops, write=True) as db:
                j.event(db, op, aid, "local_capture_repair")
        if not acknowledged:
            state = process(ctx, op, aid, repair=bool(original), readback_only=bool(marker))
            if state != "stored":
                raise RecoveryStop("Canonical writer stopped: " + state)
        self.hook("after_ack", page.task, aid)
        with j.connection(ctx.db) as db:
            marker = db.execute("SELECT * FROM v2_capture_commits WHERE attempt=?", (aid,)).fetchone()
            if not marker:
                raise RecoveryStop("Canonical commit missing")
            verify_marker(db, marker, page.task, path.relative_to(ctx.root).as_posix(), receipt, members)
            outcomes = json.loads(marker["dispositions"])
            recovered = db.execute("SELECT count(*) FROM observation_gaps WHERE recovered_run_id=?", (op,)).fetchone()[0]
            detected = db.execute("SELECT count(*) FROM observation_gaps WHERE detected_run_id=?", (op,)).fetchone()[0]
        accepted = {m[2] for m, (_, state, _) in zip(members, outcomes) if state in ("inserted", "matching")}
        inserted = sum(state == "inserted" for _, state, _ in outcomes)
        # Persist repairs across a subsequent hard exit after acknowledgement.
        with j.connection(self.ops) as db:
            repair_events = db.execute("SELECT detail FROM events WHERE op=? AND kind='local_capture_repair'", (op,)).fetchone()
        missing = page.count - len(accepted)
        # The response was durably processed. Missing market periods stay visible in the range ledger.
        finish(ctx, op, "complete")
        return dict(outcome="partial" if missing else "stored", targets=page.count, wire=1,
                    returned=len(members), returned_keys=len({m[2] for m in members}), accepted=len(accepted),
                    matched=sum(s == "matching" for _, s, _ in outcomes), inserted=inserted,
                    local_repair_rows=inserted if saved_only or repair_events else 0,
                    duplicates=sum(s == "duplicate_in_capture" for _, s, _ in outcomes),
                    conflicts=sum(s == "canonical_conflict" for _, s, _ in outcomes),
                    recovered_gaps=recovered, new_gap_records=detected, unresolved=missing,
                    source=marker["source_id"], attempt=aid, bytes=receipt["bytes"], sha256=receipt["sha256"])
