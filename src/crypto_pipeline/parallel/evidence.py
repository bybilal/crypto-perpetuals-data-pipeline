"""Publish immutable v2 review frames from quiescent laboratory evidence."""

from collections import Counter, defaultdict
from contextlib import closing
import hashlib, json, sqlite3
from .model import STEP, utc_ms
from .journal import connection, task_for
from .capture import finalized, DigestMismatch
from .writer import validate
from ..gaps import GRACE, STREAMS
from ..storage.records import COLUMNS

VERSION = "2.0"
POLICY = "native-five-minute/1"
DAY_MS = 86400000
DDL = """
CREATE TABLE manifest(version TEXT PRIMARY KEY,environment TEXT,run_id TEXT,day INTEGER,policy TEXT);
CREATE TABLE frames(id TEXT PRIMARY KEY,title TEXT,observed INTEGER,as_of INTEGER,run_id TEXT,activity TEXT);
CREATE TABLE instruments(symbol TEXT PRIMARY KEY,native TEXT,quote TEXT,start INTEGER);
CREATE TABLE periods(frame TEXT REFERENCES frames(id),symbol TEXT REFERENCES instruments(symbol),ds TEXT,end INTEGER,status TEXT,present INTEGER,ready INTEGER,due INTEGER,evidence TEXT,PRIMARY KEY(frame,symbol,ds,end));
CREATE INDEX fleet_issues ON periods(frame,status,symbol);
CREATE TABLE receipts(frame TEXT REFERENCES frames(id),id TEXT,doc TEXT,PRIMARY KEY(frame,id));
CREATE TABLE stream_summary(frame TEXT,symbol TEXT,ds TEXT,expected INTEGER,stored INTEGER,ready INTEGER,issues TEXT,PRIMARY KEY(frame,symbol,ds));
"""


def compact(v):
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False)


def policy(present, attributed, rehash, value, ack, identity, *, due=True):
    def check(v):
        return "pass" if v is True else "fail" if v is False else "unknown"

    checks = {
        k: check(v)
        for k, v in dict(
            canonical_presence=present,
            source_attribution=attributed,
            raw_rehash=rehash,
            source_value_match=value,
            persistence_resolved=ack,
            native_units=identity,
        ).items()
    }
    checks["underlying_conversion"] = "not_applicable"
    required = tuple(k for k in checks if k != "underlying_conversion")
    reasons = [k for k in required if checks[k] != "pass"]
    return dict(
        policy=POLICY, checks=checks, mandatory=required, ready=not reasons, reasons=reasons
    )


def classify(present, temporal, owner, attempts):
    if present is True:
        if owner.get("rehash") is False or owner.get("match") is False:
            return "stored_integrity_failed"
        if owner.get("rehash") is not True or owner.get("match") is not True:
            return "stored_integrity_unknown"
        if owner.get("ack") is not True:
            return "stored_unconfirmed"
        return "stored_repaired" if owner.get("repair") else "stored"
    last = attempts[-1] if attempts else {}
    if present is None:
        return "commit_unconfirmed" if last.get("state") == "commit_unconfirmed" else "unknown"
    if temporal != "due":
        return temporal
    if last.get("state") == "commit_unconfirmed":
        return "commit_unconfirmed"
    for a in reversed(attempts):
        if a.get("state") == "write_failed" and a["valid"] is True and a["usable"] is True:
            return "write_failed_preserved"
    state = last.get("state")
    if state == "captured" or (state == "validated" and last.get("found") is not False):
        return "awaiting_write"
    if state == "integrity_failed" or last.get("usable") is False:
        return "integrity_issue"
    if state == "rejected" or last.get("valid") is False:
        return "rejected"
    if last.get("found") is False:
        return "omitted"
    if state == "request_failed":
        return "request_failed"
    if state in ("evidence_unknown", "admitted"):
        return "unknown"
    return "missing"


def start_review(ctx, dest, day, run_id):
    if dest.exists():
        raise FileExistsError(dest)
    if day % DAY_MS:
        raise ValueError("UTC day must start at midnight")
    with closing(sqlite3.connect(dest)) as db:
        db.executescript(DDL)
        db.execute(
            "INSERT INTO manifest VALUES(?,?,?,?,?)",
            (VERSION, "synthetic-recorded", run_id, day, POLICY),
        )
        db.executemany(
            "INSERT INTO instruments VALUES(?,?,?,?)",
            [(i.symbol, i.native, i.quote, i.start) for i in ctx.instruments],
        )
        db.commit()


def _read(ctx, core, ops, *, pinned=False, attempt_ids=None):
    for c in () if pinned else (core, ops):
        if c is None:
            continue
        c.execute("PRAGMA query_only=ON")
        c.execute("BEGIN")
        c.execute("SELECT count(*) FROM sqlite_master").fetchone()
    events = defaultdict(list)
    selected = attempt_ids is not None
    args = (compact(attempt_ids),) if selected else ()
    clause = " WHERE attempt IN (SELECT value FROM json_each(?))" if selected else ""
    for r in ops.execute("SELECT * FROM events" + clause + " ORDER BY seq", args):
        item = dict(r)
        item["detail"] = json.loads(item["detail"])
        events[r["attempt"]].append(item)
    targets = defaultdict(list)
    audits = {}
    by_source = {}
    receipts = {}
    for r in ops.execute(
        """SELECT a.*,t.symbol,t.ds,t.targets,t.kind,t.op FROM attempts a JOIN tasks t ON t.id=a.task """
        + (" WHERE a.id IN (SELECT value FROM json_each(?))" if selected else "")
        + " ORDER BY a.admitted,a.rowid",
        args,
    ):
        a = dict(r)
        aid = a["id"]
        task = task_for(a)
        checked = utc_ms()
        usable = None
        measured_digest = audit_error = None
        parsed = {}
        receipt = {}
        captured = bool(a["path"])
        if captured or (ctx.raw / "v2" / aid).is_dir():
            captured = True
            try:
                receipt, path, data = finalized(ctx, aid)
                measured_digest = receipt["sha256"]
                usable = a["digest"] == receipt["sha256"] if a["digest"] is not None else None
                members, _ = validate(task, receipt, data)
                for idx, m, b, why, row in members:
                    if why in ("valid", "off_grid"):
                        parsed[m] = row
            except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
                audit_error = f"{type(exc).__name__}: {exc}"[:160]
                if isinstance(exc, DigestMismatch):
                    measured_digest = exc.observed
                if usable is None and not isinstance(exc, PermissionError):
                    usable = False
        recorded = defaultdict(list)
        for m in ops.execute(
            "SELECT market_ms,cover_ms,valid,reason FROM members WHERE attempt=? ORDER BY ordinal",
            (aid,),
        ):
            if m["cover_ms"] is not None:
                recorded[m["cover_ms"]].append(dict(m))
        commit = (
            core.execute("SELECT * FROM v2_capture_commits WHERE attempt=?", (aid,)).fetchone()
            if core
            else None
        )
        if commit and commit["source_id"] and not getattr(ctx, "replay_only", False):
            by_source[commit["source_id"]] = aid
        audits[aid] = (usable, parsed, checked)
        attempts = events[aid]
        validated = any(ev["kind"] == "validated" for ev in attempts)
        info = dict(
            id=aid,
            op=a["op"],
            symbol=task.symbol,
            ds=task.dataset,
            kind=task.kind,
            number=a["number"],
            worker=a["worker"],
            generation=a["generation"],
            state=a["state"],
            admitted=a["admitted"],
            received=a["received"],
            ack=a["ack"],
            commit_ms=None,
            repair=a["repair"],
            code=a["code"],
            reason=a["reason"],
            path=a["path"],
            sha256=a["digest"],
            bytes=a["bytes"],
            raw_saved=captured,
            raw_rehash=usable,
            measured_sha256=measured_digest,
            audit_error=audit_error,
            checked_at=checked,
            replay_source=receipt.get("replay_source"),
            indexed_by=commit["operation"] if commit else None,
            source_id=commit["source_id"] if commit else None,
            targets=list(task.targets),
            events=attempts,
        )
        receipts[aid] = info
        for end in task.targets:
            results = recorded.get(end, [])
            targets[(task.symbol, task.dataset, end)].append(
                dict(
                    id=aid,
                    state=a["state"],
                    saved=captured,
                    found=bool(results) if validated else None,
                    valid=any(m["valid"] for m in results) if results else None,
                    usable=(usable and end in parsed)
                    if any(m["valid"] for m in results)
                    else usable,
                    membership=[m["reason"] for m in results],
                )
            )
    return targets, audits, by_source, receipts, events


def frame(ctx, dest, frame_id, title, run_id, *, as_of=None, core_access=True):
    from contextlib import ExitStack

    with ExitStack() as stack:
        ops = stack.enter_context(connection(ctx.ops))
        core = stack.enter_context(connection(ctx.db)) if core_access else None
        targets, audits, by_source, receipts, events = _read(ctx, core, ops)
        out = stack.enter_context(closing(sqlite3.connect(dest)))
        out.execute("PRAGMA foreign_keys=ON")
        day = out.execute("SELECT day FROM manifest").fetchone()[0]
        now = ctx.now() if as_of is None else as_of
        sources = (
            {r["id"]: dict(r) for r in core.execute("SELECT * FROM raw_files")} if core else {}
        )
        stored = {}
        if core:
            for ds, table in STREAMS.items():
                for row in core.execute(
                    f"SELECT * FROM {table} WHERE bucket_end_ms>=? AND bucket_end_ms<?",
                    (day, day + DAY_MS),
                ):
                    stored[row["symbol"], ds, row["bucket_end_ms"]] = dict(row)
        gate = dict(ops.execute("SELECT * FROM config").fetchone())
        admissions = [e for group in events.values() for e in group if e["kind"] == "admitted"]
        states = [
            dict(r)
            for r in ops.execute("SELECT kind,state,count(*) AS n FROM tasks GROUP BY kind,state")
        ]
        active = [
            dict(r)
            for r in ops.execute(
                """SELECT a.worker,a.state,a.id,t.symbol,t.ds,t.kind,t.op FROM attempts a JOIN tasks t ON t.id=a.task ORDER BY a.admitted DESC,a.rowid DESC"""
            )
        ]
        lanes = {}
        for a in active:
            item = receipts[a["id"]]
            a["end"] = next(iter(item["targets"]), None)
            lanes.setdefault(a["worker"], a)
        chron = sorted((e for group in events.values() for e in group), key=lambda x: x["seq"])
        milestone = lambda e: e["kind"] in (
            "provider_stop",
            "write_failed",
            "commit_unconfirmed",
            "readback_ack",
            "repair_checked",
            "request_failed",
            "integrity_failed",
            "evidence_unknown",
        )
        for e in chron:
            receipt = receipts.get(e["attempt"])
            if receipt:
                e["target"] = [
                    receipt["symbol"],
                    receipt["ds"],
                    next(iter(receipt["targets"]), None),
                ]
        activity = dict(
            tasks=states,
            lanes=list(lanes.values()),
            attempt_count=len(receipts),
            capture_count=sum(v["raw_saved"] for v in receipts.values()),
            operations=[
                dict(x) for x in ops.execute("SELECT * FROM operations ORDER BY started,id")
            ],
            gate=gate["stop"],
            generation=gate["generation"],
            budget_policy=json.loads(gate["policy"]),
            last_budget=admissions and max(admissions, key=lambda x: x["seq"])["detail"] or None,
            incidents=[e for e in chron if milestone(e)][-48:],
            recent=chron[-16:],
            pending_captures=sum(
                a["state"] in ("captured", "validated", "write_failed", "commit_unconfirmed")
                for a in active
            ),
            history_targets=sum(
                len(v["targets"]) for v in receipts.values() if v["kind"] == "recovery"
            ),
        )
        checked = utc_ms()
        with out:
            out.execute(
                "INSERT INTO frames VALUES(?,?,?,?,?,?)",
                (frame_id, title, checked, now, run_id, compact(activity)),
            )
            out.executemany(
                "INSERT INTO receipts VALUES(?,?,?)",
                ((frame_id, a, compact(v)) for a, v in receipts.items()),
            )
            for inst in ctx.instruments:
                for ds, table in STREAMS.items():
                    rows = []
                    counts = Counter()
                    due = present_due = ready_due = 0
                    for end in range(day, day + DAY_MS, STEP):
                        key = inst.symbol, ds, end
                        row = stored.get(key)
                        attempts = targets.get(key, [])
                        temporal = (
                            "outside"
                            if end < inst.start
                            else "future"
                            if end > now
                            else "grace"
                            if end + GRACE[ds] > now
                            else "due"
                        )
                        present = bool(row) if core else None
                        owner = {}
                        if row:
                            sid = row["raw_file_id"]
                            aid = by_source.get(sid)
                            src = sources.get(sid)
                            usable, parsed, at = audits.get(aid, (None, {}, None))
                            v = receipts.get(aid, {})
                            attributed = bool(
                                src
                                and v
                                and (src["file_path"], src["sha256"], src["symbol"], src["dataset"])
                                == (v["path"], v["sha256"], inst.symbol, ds)
                            )
                            matched = (
                                all(parsed[end][col] == row[col] for col in COLUMNS[table])
                                if usable and end in parsed and attributed
                                else None
                            )
                            owner = dict(
                                id=aid,
                                source_id=sid,
                                attributed=attributed,
                                rehash=usable,
                                match=matched,
                                checked_at=at,
                                ack=v.get("ack") is not None,
                                repair=v.get("repair")
                                if v.get("repair")
                                and any(
                                    e["kind"] == "readback_ack" and e["op"] == v.get("repair")
                                    for e in v["events"]
                                )
                                and v.get("indexed_by") == v.get("repair")
                                else None,
                                values={c: row[c] for c in COLUMNS[table]},
                            )
                        state = classify(present, temporal, owner, attempts)
                        qual = policy(
                            present,
                            owner.get("attributed"),
                            owner.get("rehash"),
                            owner.get("match"),
                            owner.get("ack"),
                            True,
                        )
                        details = (
                            dict(owner=owner, attempts=attempts, quality=qual)
                            if row or attempts
                            else None
                        )
                        maturity = temporal == "due"
                        if maturity:
                            due += 1
                            present_due += int(present is True)
                            ready_due += int(qual["ready"])
                        counts[state] += 1
                        rows.append(
                            (
                                frame_id,
                                inst.symbol,
                                ds,
                                end,
                                state,
                                present,
                                qual["ready"],
                                maturity,
                                compact(details) if details else None,
                            )
                        )
                    out.executemany("INSERT INTO periods VALUES(?,?,?,?,?,?,?,?,?)", rows)
                    out.execute(
                        "INSERT INTO stream_summary VALUES(?,?,?,?,?,?,?)",
                        (frame_id, inst.symbol, ds, due, present_due, ready_due, compact(counts)),
                    )
        return activity


def seal(dest):
    with closing(sqlite3.connect(dest)) as c:
        if (
            c.execute("PRAGMA integrity_check").fetchone() != ("ok",)
            or c.execute("PRAGMA foreign_key_check").fetchall()
        ):
            raise ValueError("Snapshot failed integrity")
        manifest = c.execute(
            "SELECT version,environment,run_id,day,policy FROM manifest"
        ).fetchone()
        frames = c.execute("SELECT id FROM frames ORDER BY rowid").fetchall()
    with dest.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    result = dict(
        format="engine-review/2",
        environment=manifest[1],
        run_id=manifest[2],
        frames=[f[0] for f in frames],
        database=dest.name,
        sha256=digest,
    )
    with (dest.parent / "review-manifest.json").open("x") as f:
        json.dump(result, f, indent=2)
    return result
