"""Indexed multi-day coverage from one changing, synthetic SQLite WAL snapshot."""

import hashlib
import json
import sqlite3
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, timezone
from . import evidence
from .journal import connection
from .model import Context, STEP, utc_ms
from ..gaps import GRACE, STREAMS
from ..storage.records import COLUMNS

DAY = 86400000
SEMANTICS = "coverage/3.1"
POLICY = "exact-lab/2"
PROVIDER = "synthetic-binance"
REGISTRY = {
    # Label, visual token, icon and eligibility are independent of presentation color.
    "stored": ("Stored", "green", "✓", "none"),
    "stored_recovered": ("Stored after recovery", "green", "↗", "none"),
    "stored_repaired": ("Stored after local repair", "green", "↺", "none"),
    "stored_integrity_failed": ("Stored · integrity failed", "red", "!", "investigate"),
    "stored_integrity_unknown": ("Stored · integrity unknown", "gray", "?", "investigate"),
    "stored_unconfirmed": ("Stored · acknowledgement unknown", "gray", "?", "readback"),
    "write_failed_preserved": ("Write failed · validated data preserved", "purple", "◆", "repair"),
    "missing": ("Missing", "yellow", "−", "recover"),
    "omitted": ("Missing · provider omitted target", "yellow", "○", "investigate"),
    "request_failed": ("Failed request", "red", "!", "investigate"),
    "exhausted": ("Retry budget exhausted", "red", "!", "investigate"),
    "integrity_issue": ("Capture integrity failed", "red", "!", "investigate"),
    "rejected": ("Invalid response", "red", "×", "investigate"),
    "grace": ("Publication grace", "gray", "◷", "wait"),
    "future": ("Future", "gray", "·", "wait"),
    "outside": ("Outside monitoring", "gray", "/", "none"),
    "awaiting_write": ("Awaiting write", "gray", "…", "wait"),
    "commit_unconfirmed": ("Commit uncertain", "gray", "?", "readback"),
    "unknown": ("Evidence unknown", "gray", "?", "investigate"),
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS workshop(instance TEXT PRIMARY KEY,registry TEXT,lo INTEGER,hi INTEGER,asof INTEGER,rev INTEGER NOT NULL DEFAULT 0,checked INTEGER,watermark INTEGER,provider TEXT NOT NULL DEFAULT 'synthetic-binance');
CREATE TABLE IF NOT EXISTS target(symbol TEXT,ds TEXT,end INTEGER,temporal TEXT,status TEXT,origin TEXT,action TEXT,aid TEXT,sid INTEGER,episode TEXT,wave TEXT,facts TEXT,PRIMARY KEY(symbol,ds,end)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS target_page ON target(end,symbol,ds);
CREATE INDEX IF NOT EXISTS target_status ON target(status,end,symbol,ds);
CREATE INDEX IF NOT EXISTS target_origin ON target(origin,end);
CREATE INDEX IF NOT EXISTS target_wave ON target(wave,end);
CREATE INDEX IF NOT EXISTS target_episode ON target(episode,end);
CREATE TABLE IF NOT EXISTS coverage_attempts(symbol TEXT,ds TEXT,end INTEGER,aid TEXT REFERENCES attempts(id),PRIMARY KEY(symbol,ds,end,aid)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS audit_receipts(id TEXT PRIMARY KEY,doc TEXT);
CREATE TABLE IF NOT EXISTS plans(id TEXT PRIMARY KEY,token TEXT UNIQUE,request_hash TEXT,doc TEXT,digest TEXT,status TEXT,result TEXT);
CREATE INDEX IF NOT EXISTS plan_by_incident ON plans(json_extract(doc,'$.incident'));
CREATE TABLE IF NOT EXISTS plan_claims(symbol TEXT,ds TEXT,end INTEGER,plan TEXT REFERENCES plans(id),PRIMARY KEY(symbol,ds,end));
CREATE TABLE IF NOT EXISTS plan_steps(plan TEXT REFERENCES plans(id),seq INTEGER,op TEXT UNIQUE,episode TEXT,status TEXT,outcome TEXT,PRIMARY KEY(plan,seq));
"""


class Conflict(ValueError):
    pass


class Lab(Context):
    @property
    def ops(self):
        return self.db


def pack(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(obj):
    return hashlib.sha256(pack(obj).encode()).hexdigest()


def identity(instance, symbol, ds, end, provider=PROVIDER):
    return [instance, provider, symbol, ds, "5m", end]


def simplify(r):
    return [r["symbol"], r["ds"], r["end"]]


def meta(c):
    return {"provider": PROVIDER, **dict(c.execute("SELECT * FROM workshop").fetchone())}


def temporal(ctx, inst, ds, end):
    return (
        "outside"
        if end < inst.start
        else "future"
        if end > ctx.now()
        else "grace"
        if end + GRACE[ds] > ctx.now()
        else "due"
    )


def initialize(ctx, instance, lo, hi):
    if not isinstance(ctx, Lab) or hi - lo > 31 * DAY or min(lo, hi) % DAY or hi % DAY or lo >= hi:
        raise ValueError("Invalid laboratory window")
    with connection(ctx.db) as c:
        c.executescript(SCHEMA)
        spec = digest([vars(i) for i in ctx.instruments])
        with c:
            c.execute(
                "INSERT INTO workshop(instance,registry,lo,hi,asof,provider) VALUES(?,?,?,?,?,?)",
                (instance, spec, lo, hi, ctx.now(), getattr(ctx, "provider", PROVIDER)),
            )
            for i in ctx.instruments:
                for ds in STREAMS:

                    def records():
                        for end in range(lo, hi, STEP):
                            when = temporal(ctx, i, ds, end)
                            state = "missing" if when == "due" else when
                            action = (
                                "outside_retention"
                                if state == "missing" and ds == "oi" and end < ctx.now() - 30 * DAY
                                else REGISTRY[state][3]
                            )
                            yield (i.symbol, ds, end, when, state, "unknown", action)

                    c.executemany(
                        "INSERT INTO target(symbol,ds,end,temporal,status,origin,action) VALUES(?,?,?,?,?,?,?)",
                        records(),
                    )


@contextmanager
def view(ctx):
    c = sqlite3.connect(ctx.db.as_uri() + "?mode=ro", uri=True, timeout=0.5)
    c.row_factory = sqlite3.Row
    try:
        c.execute("PRAGMA query_only=ON")
        c.execute("BEGIN")
        if not c.execute("SELECT rev FROM workshop").fetchone()[0]:
            raise Conflict("Coverage has not been published")
        yield c
    finally:
        c.close()


def publish(ctx, exact=None, transaction=None):
    # The candidate shares a database between canonical and dispatch tables. A short exclusive
    # publication boundary prevents mixed commits. Only targets with receipt/row evidence need overlay.
    with (
        nullcontext(transaction)
        if transaction is not None
        else connection(ctx.db, write=True, timeout=3)
    ) as c:
        m = meta(c)
        scoped = exact is not None
        keys = set(tuple(x) for x in (exact or ()))
        dirty = [
            r[0]
            for r in c.execute(
                "SELECT DISTINCT attempt FROM events WHERE seq>? AND attempt IS NOT NULL",
                (m["watermark"] or 0,),
            )
        ]
        requested = list(
            c.execute(
                """SELECT t.symbol,t.ds,t.targets,a.id FROM attempts a JOIN tasks t ON t.id=a.task"""
                + (" WHERE a.id IN (SELECT value FROM json_each(?))" if scoped else ""),
                (pack(dirty),) if scoped else (),
            )
        )
        for sym, ds, ends, aid in requested:
            page = [(sym, ds, end, aid) for end in json.loads(ends)]
            c.executemany("INSERT OR IGNORE INTO coverage_attempts VALUES(?,?,?,?)", page)
            keys.update(row[:3] for row in page)
        key_json = pack(sorted(keys))
        exact_sql = "(symbol,ds,end) IN (SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]'),json_extract(value,'$[2]') FROM json_each(?))"
        aids = (
            [
                r[0]
                for r in c.execute(
                    "SELECT DISTINCT aid FROM coverage_attempts WHERE " + exact_sql, (key_json,)
                )
            ]
            if scoped
            else None
        )
        targets, audits, by_source, receipts, _ = evidence._read(
            ctx, c, c, pinned=True, attempt_ids=aids
        )
        source_filter = " WHERE id IN (SELECT value FROM json_each(?))" if scoped else ""
        sources = {
            r["id"]: r
            for r in c.execute(
                "SELECT * FROM raw_files" + source_filter,
                (pack(list(by_source)),) if scoped else (),
            )
        }
        stored = {}
        for ds, table in STREAMS.items():
            if scoped:
                rows = c.execute(
                    f"""SELECT * FROM {table} WHERE (symbol,bucket_end_ms) IN
                    (SELECT json_extract(value,'$[0]'),json_extract(value,'$[2]') FROM json_each(?) WHERE json_extract(value,'$[1]')=?)""",
                    (key_json, ds),
                )
            else:
                rows = c.execute(
                    f"SELECT * FROM {table} WHERE bucket_end_ms>=? AND bucket_end_ms<?",
                    (m["lo"], m["hi"]),
                )
            stored.update({(r["symbol"], ds, r["bucket_end_ms"]): r for r in rows})
        links = {
            r["op"]: (r["plan"], r["episode"])
            for r in c.execute("SELECT op,plan,episode FROM plan_steps")
        }
        episodes = {
            r["op"]: r["episode"] for r in c.execute("SELECT * FROM episode_ops ORDER BY rowid")
        }
        starts = {i.symbol: i for i in ctx.instruments}
        previous = (
            set()
            if scoped
            else {
                tuple(r)
                for r in c.execute("SELECT symbol,ds,end FROM target WHERE facts IS NOT NULL")
            }
        )
        for sym, ds, end in keys if scoped else previous | set(targets) | set(stored):
            if not m["lo"] <= end < m["hi"] or sym not in starts or ds not in STREAMS:
                continue
            key = (sym, ds, end)
            attempts = targets.get(key, [])
            row = stored.get(key)
            owner = {}
            if row:
                sid = row["raw_file_id"]
                aid = by_source.get(sid)
                v = receipts.get(aid, {})
                src = sources.get(sid)
                usable, parsed, checked = audits.get(aid, (None, {}, None))
                attributed = bool(
                    v
                    and src
                    and (src["file_path"], src["sha256"], src["symbol"], src["dataset"])
                    == (v["path"], v["sha256"], sym, ds)
                )
                match = (
                    all(parsed[end][col] == row[col] for col in COLUMNS[STREAMS[ds]])
                    if attributed and usable and end in parsed
                    else None
                )
                repair = (
                    v.get("repair")
                    if v.get("repair") and v.get("indexed_by") == v["repair"]
                    else None
                )
                owner = dict(
                    id=aid,
                    source_id=sid,
                    attributed=attributed if v else None,
                    rehash=usable,
                    match=match,
                    ack=(v.get("ack") is not None) if v else None,
                    repair=repair,
                    values={k: row[k] for k in COLUMNS[STREAMS[ds]]},
                )
                if hasattr(ctx, "original_evidence") and not aid:
                    original = ctx.original_evidence(sym, ds, row)
                    if original:
                        owner.update(original)
            when = temporal(ctx, starts[sym], ds, end)
            state = evidence.classify(bool(row), when, owner, attempts)
            last = attempts[-1] if attempts else {}
            aid = owner.get("id") or last.get("id")
            if state == "write_failed_preserved":
                aid = next(
                    a["id"]
                    for a in reversed(attempts)
                    if a["state"] == "write_failed" and a["usable"] and a["valid"]
                )
            r = receipts.get(aid, {})
            if state == "request_failed" and any(
                ev["detail"].get("disposition") == "exhausted" for ev in r.get("events", [])
            ):
                state = "exhausted"
            if state == "stored" and r.get("kind") == "recovery":
                state = "stored_recovered"
            action = REGISTRY[state][3]
            if (
                not row
                and when == "due"
                and state in ("exhausted", "request_failed")
                and any(
                    ev["kind"] == "request_failed"
                    and ev["detail"].get("classification") in ("network", "timeout")
                    for ev in r.get("events", [])
                )
            ):
                # A new reviewed plan may cover an observed transport interruption.
                # The ended operation and its exhausted retry budget remain immutable.
                action = "recover"
            if action == "recover" and ds == "oi" and end < ctx.now() - 30 * DAY:
                action = "outside_retention"
            origin = (
                (
                    "local_repair"
                    if owner.get("repair")
                    else "recovery"
                    if r.get("kind") == "recovery"
                    else "fresh"
                )
                if row and owner.get("id") and r
                else "unknown"
            )
            op = owner.get("repair") or r.get("op")
            wave, epi = links.get(op, (None, None))
            quality = evidence.policy(
                bool(row),
                owner.get("attributed"),
                owner.get("rehash"),
                owner.get("match"),
                owner.get("ack"),
                True,
            )
            detail = dict(owner=owner, attempts=attempts, quality=quality)
            c.execute(
                """UPDATE target SET status=?,temporal=?,origin=?,action=?,aid=?,sid=?,episode=?,wave=?,facts=?
                WHERE symbol=? AND ds=? AND end=?""",
                (
                    state,
                    when,
                    origin,
                    action,
                    aid,
                    owner.get("source_id"),
                    epi or episodes.get(op),
                    wave,
                    pack(detail) if row or attempts else None,
                    *key,
                ),
            )
        c.executemany(
            "INSERT OR REPLACE INTO audit_receipts VALUES(?,?)",
            ((aid, pack(v)) for aid, v in receipts.items()),
        )
        c.execute(
            "UPDATE workshop SET rev=rev+1,checked=?,watermark=(SELECT coalesce(max(seq),0) FROM events)",
            (utc_ms(),),
        )
        return meta(c)


def advance(ctx):
    """Publish one forward clock movement, extending at most one UTC day per transaction."""
    from dataclasses import replace

    asof = ctx.now()
    fixed = replace(ctx, now=lambda: asof)
    with connection(ctx.db, write=True, timeout=3) as c:
        old = meta(c)
        end_day = (asof // DAY + 1) * DAY
        if asof < old["asof"] or asof - old["asof"] > DAY or end_day > old["hi"] + DAY:
            raise ValueError("Clock must advance by at most one day")
        if old["asof"] == asof:
            return old
        for instrument in ctx.instruments:
            for ds in STREAMS:
                c.executemany(
                    """INSERT INTO target(symbol,ds,end,temporal,status,origin,action)
                    VALUES(?,?,?,'future','future','unknown','wait')""",
                    ((instrument.symbol, ds, end) for end in range(old["hi"], end_day, STEP)),
                )
        c.execute("UPDATE workshop SET hi=max(hi,?),asof=?", (end_day, asof))
        # Include prior grace buckets and newly elapsed boundaries. UTC keys never move.
        keys = list(
            c.execute(
                "SELECT symbol,ds,end FROM target WHERE end BETWEEN ? AND ?",
                (old["asof"] - max(GRACE.values()), asof),
            )
        )
        for instrument in ctx.instruments:
            if instrument.start >= old["hi"]:
                c.execute(
                    """UPDATE target SET temporal='outside',status='outside',action='none'
                    WHERE symbol=? AND end>=? AND end<?""",
                    (instrument.symbol, old["hi"], instrument.start),
                )
        c.execute(
            """UPDATE target SET action='outside_retention' WHERE ds='oi' AND action='recover'
            AND end>=? AND end<?""",
            (old["asof"] - 30 * DAY, asof - 30 * DAY),
        )
        return publish(fixed, [tuple(k) for k in keys], transaction=c)


def day_ms(s):
    if type(s) != str or len(s) != 10:
        raise ValueError("Use YYYY-MM-DD")
    d = date.fromisoformat(s)
    if d.isoformat() != s:
        raise ValueError("Use ISO UTC dates")
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp() * 1000)


def normalize(c, q):
    if not isinstance(q, dict) or set(q) - {
        "symbols",
        "datasets",
        "statuses",
        "range",
        "from",
        "until",
        "origin",
        "action",
        "episode",
        "wave",
    }:
        raise ValueError("Unknown filter")
    m = meta(c)
    day = m["asof"] // DAY * DAY
    span = q.get("range", "today")
    ranges = {
        "today": (day, day + DAY),
        "yesterday": (day - DAY, day),
        "week": (day - 6 * DAY, day + DAY),
        "all": (m["lo"], m["hi"]),
    }
    if span == "custom":
        lo, hi = day_ms(q.get("from")), day_ms(q.get("until"))
    elif span in ranges:
        lo, hi = ranges[span]
    else:
        raise ValueError("Invalid range")
    if lo >= hi or hi - lo > 366 * DAY:
        raise ValueError("Invalid inclusive/exclusive range")
    out = dict(lo=lo, hi=hi)
    for field, allowed in (
        ("symbols", {r[0] for r in c.execute("SELECT symbol FROM instruments")}),
        ("datasets", set(STREAMS)),
        ("statuses", set(REGISTRY)),
    ):
        v = q.get(field, [])
        if (
            not isinstance(v, list)
            or len(v) > 80
            or any(not isinstance(x, str) or x not in allowed for x in v)
        ):
            raise ValueError("Invalid " + field)
        out[field] = sorted(set(v))
    for name in ("origin", "action", "episode", "wave"):
        val = q.get(name)
        if val is not None and (not isinstance(val, str) or not 1 <= len(val) <= 128):
            raise ValueError("Invalid facet")
        out[name] = val
    return out


def where(n, ignore_status=False):
    filters = ["end>=?", "end<?"]
    args = [n["lo"], n["hi"]]
    for key, col in (("symbols", "symbol"), ("datasets", "ds"), ("statuses", "status")):
        v = n[key]
        if v and not (ignore_status and key == "statuses"):
            filters.append(col + " IN (" + ",".join("?" for _ in v) + ")")
            args += v
    for name in ("origin", "action", "episode", "wave"):
        if n[name]:
            filters.append(name + "=?")
            args.append(n[name])
    return " AND ".join(filters), args


def public(r, instance, provider=PROVIDER):
    return dict(
        id=identity(instance, *simplify(r), provider),
        status=r["status"],
        temporal=r["temporal"],
        origin=r["origin"],
        action=r["action"],
        attempt=r["aid"],
        source=r["sid"],
        episode=r["episode"],
        wave=r["wave"],
    )


def lookup(c, key):
    r = c.execute("SELECT * FROM target WHERE symbol=? AND ds=? AND end=?", tuple(key)).fetchone()
    if not r:
        raise ValueError("Period outside laboratory calendar")
    return r


def key_for(m, full):
    if (
        not isinstance(full, list)
        or len(full) != 6
        or full[:2] != [m["instance"], m["provider"]]
        or full[4] != "5m"
        or type(full[5]) != int
        or full[5] % STEP
        or full[3] not in STREAMS
        or type(full[2]) != str
    ):
        raise ValueError("Invalid environment or period identity")
    return full[2], full[3], full[5]


def discover(c, q, cursor=None, limit=36):
    if type(limit) != int or not 1 <= limit <= 128:
        raise ValueError("Page size must be 1–128")
    m = meta(c)
    n = normalize(c, q)
    clause, args = where(n)
    base, params = where(n, True)
    fingerprint = digest(n)
    facets = dict(
        c.execute("SELECT status,count(*) FROM target WHERE " + base + " GROUP BY status", params)
    )
    total = sum(v for k, v in facets.items() if not n["statuses"] or k in n["statuses"])
    if cursor:
        if (
            not isinstance(cursor, list)
            or len(cursor) != 5
            or cursor[0:2] != [m["rev"], fingerprint]
        ):
            raise Conflict("Coverage or filters changed; return to first page")
        clause += " AND (end,symbol,ds)>(?,?,?)"
        args += cursor[2:]
    rows = list(
        c.execute(
            "SELECT symbol,ds,end,status,temporal,origin,action,aid,sid,episode,wave FROM target WHERE "
            + clause
            + " ORDER BY end,symbol,ds LIMIT ?",
            [*args, limit + 1],
        )
    )
    last = rows[limit - 1] if len(rows) > limit else None
    return dict(
        meta=m,
        facets=facets,
        total=total,
        rows=[public(r, m["instance"], m["provider"]) for r in rows[:limit]],
        cursor=[m["rev"], fingerprint, last["end"], last["symbol"], last["ds"]] if last else None,
    )


def period(c, full):
    m = meta(c)
    r = lookup(c, key_for(m, full))
    doc = public(r, m["instance"], m["provider"])
    detail = (
        json.loads(r["facts"])
        if r["facts"]
        else dict(
            owner={}, attempts=[], quality=evidence.policy(False, None, None, None, None, True)
        )
    )
    detail["attempt_count"] = len(detail["attempts"])
    detail["attempts"] = detail["attempts"][-32:]
    chosen = doc["attempt"]
    raw = c.execute("SELECT doc FROM audit_receipts WHERE id=?", (chosen,)).fetchone()
    receipt = json.loads(raw[0]) if raw else None
    if receipt:
        receipt["events"] = receipt["events"][-16:]
    return dict(**doc, **detail, receipt=receipt, revision=m["rev"])


def matrix(c, sym, day, q):
    m = meta(c)
    lo = day_ms(day)
    clause, args = where(normalize(c, q))
    rows = list(
        c.execute(
            "SELECT ds,end,status,("
            + clause
            + ") AS matches FROM target WHERE symbol=? AND end>=? AND end<? ORDER BY end,ds",
            [*args, sym, lo, lo + DAY],
        )
    )
    if not rows:
        raise ValueError("Contract/day outside laboratory calendar")
    return dict(
        symbol=sym,
        day=day,
        instance=m["instance"],
        revision=m["rev"],
        cells=[list(r) for r in rows],
    )
