"""Resumable two-contract integrity publication over a fixed SQLite backup and raw inventory."""

import argparse
from contextlib import closing
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import time
from urllib.parse import parse_qs, urlsplit

RULE = "archive-integrity-1.1"
STEP = 300000
SYMBOLS = ("BTCUSDT", "1000PEPEUSDT")
MAX_FILE = 8 << 20
FIELDS = {
    "oi": (
        "source_timestamp_ms",
        "bucket_end_ms",
        "oi_quantity",
        "oi_notional_quote",
        "cmc_supply",
    ),
    "klines": (
        "open_ms",
        "close_ms",
        "bucket_end_ms",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "base_volume",
        "quote_volume",
        "trade_count",
        "taker_buy_base",
        "taker_buy_quote",
    ),
}
SCHEMA = """
CREATE TABLE publication(rule TEXT, snapshot TEXT, snapshot_hash TEXT, archive TEXT, created_ms INTEGER, published_ms INTEGER);
CREATE TABLE files(path TEXT PRIMARY KEY,kind TEXT,source_id INTEGER,symbol TEXT,ds TEXT,interval TEXT,retrieved INTEGER,
 baseline TEXT,n_records INTEGER,identity TEXT,captures TEXT,physical TEXT,hash_state TEXT,digest TEXT,nbytes INTEGER,
 parsed TEXT,meaning TEXT,scope TEXT,scope_expected INTEGER,scope_missing INTEGER,verified_ms INTEGER);
CREATE TABLE periods(symbol TEXT,ds TEXT,market INTEGER,bucket INTEGER,owner INTEGER,fields TEXT,wave TEXT,recovered_ms INTEGER,
 PRIMARY KEY(symbol,ds,market));
CREATE TABLE windows(symbol TEXT,ds TEXT,first INTEGER,last INTEGER,asof INTEGER);
CREATE TABLE members(path TEXT,ordinal INTEGER,symbol TEXT,ds TEXT,market INTEGER,result TEXT,lexical INTEGER,detail TEXT,
 PRIMARY KEY(path,ordinal));
CREATE INDEX member_period ON members(symbol,ds,market);
CREATE INDEX source_owner ON files(kind,source_id);
CREATE TABLE notes(path TEXT,code TEXT,detail TEXT);
"""


def now():
    return time.time_ns() // 1000000


def packed(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def readonly(path):
    c = sqlite3.connect(
        path.resolve(strict=True).as_uri() + "?mode=ro&immutable=1", uri=True
    )
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA query_only=ON")
    return c


def fingerprint(s):
    return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns]


def read_fixed(path, expected):
    if not expected:
        raise FileNotFoundError(path)
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as f:
        s = os.fstat(f.fileno())
        if (
            not stat.S_ISREG(s.st_mode)
            or fingerprint(s) != expected
            or s.st_size > MAX_FILE
        ):
            raise ValueError("file type, version or size outside inventory")
        data = f.read(MAX_FILE + 1)
        if (
            len(data) != s.st_size
            or fingerprint(os.fstat(f.fileno())) != expected
            or fingerprint(path.lstat()) != expected
        ):
            raise ValueError("archive changed while reading")
    return data


def relative(value, root):
    path = Path(value)
    raw = root / "data/raw"
    full = path if path.is_absolute() else root / path
    if ".." in full.parts or not full.is_relative_to(raw):
        return "external-reference/" + hashlib.sha256(str(full).encode()).hexdigest()
    return full.relative_to(raw).as_posix()


def initialize(c, src, snapshot, root, sh):
    c.executescript("BEGIN IMMEDIATE;" + SCHEMA)
    c.execute(
        "INSERT INTO publication VALUES(?,?,?,?,?,NULL)",
        (RULE, str(snapshot), sh, str(root), now()),
    )
    raw = root / "data/raw"
    for p in sorted(raw.rglob("*")):
        s = p.lstat()
        if stat.S_ISDIR(s.st_mode):
            continue
        rel = p.relative_to(raw).as_posix()
        kind = (
            "request_sidecar"
            if rel.endswith(".request.json")
            else "out_of_scope"
            if rel.startswith("coingecko/")
            else "quarantine"
            if "quarantine" in p.relative_to(raw).parts
            else "unreferenced"
        )
        c.execute(
            "INSERT INTO files(path,kind,identity) VALUES(?,?,?)",
            (rel, kind, packed(fingerprint(s))),
        )

    def attach(path, kind, sid, sym, ds, interval, ms, digest, count):
        rel = relative(path, root)
        c.execute(
            """INSERT INTO files(path,kind,source_id,symbol,ds,interval,retrieved,baseline,n_records)
          VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(path) DO UPDATE SET kind=excluded.kind,source_id=excluded.source_id,
          symbol=excluded.symbol,ds=excluded.ds,interval=excluded.interval,retrieved=excluded.retrieved,
          baseline=excluded.baseline,n_records=excluded.n_records""",
            (rel, kind, sid, sym, ds, interval, ms, digest, count),
        )

    for r in src.execute("SELECT * FROM raw_files"):
        attach(
            r["file_path"],
            "market",
            r["id"],
            r["symbol"],
            r["dataset"],
            r["interval"],
            r["retrieved_at_ms"],
            r["sha256"],
            r["record_count"],
        )
    for r in src.execute(
        "SELECT id,file_path,sha256,retrieved_at_ms FROM metadata_sources"
    ):
        attach(
            r["file_path"],
            "metadata",
            r["id"],
            None,
            "metadata",
            None,
            r["retrieved_at_ms"],
            r["sha256"],
            None,
        )
    for r in src.execute("SELECT * FROM market_sources"):
        attach(
            r["source_key"],
            "other_provider",
            r["id"],
            None,
            None,
            None,
            r["retrieved_at_ms"],
            r["sha256"],
            None,
        )
    refs = {}
    for r in src.execute("SELECT * FROM collection_captures"):
        refs.setdefault(relative(r["raw_path"], root), []).append(dict(r))
    for rel, items in refs.items():
        c.execute(
            "INSERT INTO files(path,kind,captures) VALUES(?,'capture_only',?) ON CONFLICT(path) DO UPDATE SET captures=excluded.captures",
            (rel, packed(items)),
        )
    for ds, table in (("oi", "oi_observations"), ("klines", "price_candles")):
        for r in src.execute(
            "SELECT * FROM " + table + " WHERE symbol IN (?,?)", SYMBOLS
        ):
            values = [r[k] for k in FIELDS[ds]]
            market = values[0] if ds == "oi" else r["bucket_end_ms"]
            c.execute(
                "INSERT INTO periods VALUES(?,?,?,?,?,?,NULL,NULL)",
                (
                    r["symbol"],
                    ds,
                    market,
                    r["bucket_end_ms"],
                    r["raw_file_id"],
                    packed(values),
                ),
            )
    for r in src.execute("SELECT * FROM observation_gaps WHERE status='recovered'"):
        c.execute(
            "UPDATE periods SET wave=?,recovered_ms=? WHERE symbol=? AND ds=? AND bucket=? AND owner=?",
            (
                r["recovered_run_id"],
                r["recovered_ms"],
                r["symbol"],
                r["dataset"],
                r["bucket_end_ms"],
                r["raw_file_id"],
            ),
        )
    c.executemany(
        "INSERT INTO windows VALUES(?,?,?,?,?)",
        src.execute(
            "SELECT symbol,dataset,start_ms,checked_through_ms,reconciled_ms FROM monitoring_windows WHERE interval='5m' AND symbol IN (?,?)",
            SYMBOLS,
        ),
    )
    c.commit()


def exact_int(value):
    if (
        type(value) is int
        or isinstance(value, str)
        and value.isascii()
        and value.isdigit()
    ):
        return int(value)
    raise ValueError("invalid integer")


def number(value, positive=False):
    if isinstance(value, bool) or value is None:
        raise ValueError("invalid decimal")
    n = Decimal(str(value))
    if not n.is_finite() or n < 0 or positive and n == 0:
        raise ValueError("out of domain")
    return str(value)


def oracle(ds, sym, v):
    """Independent positional/named raw-to-SQL contract. Keep original numeric spelling."""
    if ds == "oi":
        if v["symbol"] != sym:
            raise ValueError("wrong symbol")
        k = exact_int(v["timestamp"])
        if k <= 0:
            raise ValueError("timestamp")
        supply = v.get("CMCCirculatingSupply")
        return k, [
            k,
            k if k % STEP == 0 else None,
            number(v["sumOpenInterest"]),
            number(v["sumOpenInterestValue"]),
            number(supply) if supply is not None else None,
        ]
    if not isinstance(v, list) or len(v) != 12:
        raise ValueError("expected 12 fields")
    start, end = exact_int(v[0]), exact_int(v[6])
    if start < 0 or start % STEP or end != start + STEP - 1:
        raise ValueError("candle identity")
    op, hi, lo, cl = [number(x, True) for x in v[1:5]]
    base, quote, tbase, tquote = [number(v[i]) for i in (5, 7, 9, 10)]
    trades = exact_int(v[8])
    if (
        min(map(Decimal, (op, hi, cl))) < Decimal(lo)
        or max(map(Decimal, (op, lo, cl))) > Decimal(hi)
        or Decimal(tbase) > Decimal(base)
        or Decimal(tquote) > Decimal(quote)
        or trades < 0
    ):
        raise ValueError("invalid candle bounds")
    return end + 1, [
        start,
        end,
        end + 1,
        op,
        hi,
        lo,
        cl,
        base,
        quote,
        trades,
        tbase,
        tquote,
    ]


def numeric_match(a, b):
    return len(a) == len(b) and all(
        (x is y) if x is None or y is None else Decimal(str(x)) == Decimal(str(y))
        for x, y in zip(a, b)
    )


def request_scope(c, raw, f):
    name = f["path"][:-5] + ".request.json"
    ref = c.execute(
        "SELECT identity FROM files WHERE path=? AND kind='request_sidecar'", (name,)
    ).fetchone()
    if ref is None:
        return None
    doc = json.loads(read_fixed(raw / name, json.loads(ref[0])))
    t = doc["target"]
    u = urlsplit(doc["url"])
    q = parse_qs(u.query, strict_parsing=True)
    candle = f["ds"] == "klines"
    first, last = t["first"], t["last"]
    expected = (last - first) // STEP + 1
    if not (
        u.scheme == "https"
        and u.netloc == "fapi.binance.com"
        and u.path
        == ("/fapi/v1/klines" if candle else "/futures/data/openInterestHist")
        and first % STEP == last % STEP == 0
        and 1 <= expected <= 500
        and q["symbol"] == [f["symbol"]]
        and t["symbol"] == f["symbol"]
        and t["dataset"] == f["ds"]
        and q["interval" if candle else "period"] == ["5m"]
        and int(q["limit"][0]) >= expected
        and q["startTime"] == [str(first - STEP if candle else first)]
        and q["endTime"] == [str(last - 1 if candle else last)]
    ):
        raise ValueError("sidecar disagrees with indexed request")
    return set(range(first, last + STEP, STEP))


def inspect(c, src, raw, f):
    path = f["path"]

    def note(code, message):
        c.execute("INSERT INTO notes VALUES(?,?,?)", (path, code, str(message)[:200]))

    state, hs, parsed, meaning, scope = (
        "pass",
        "unknown",
        "unknown",
        "not_applicable",
        "unknown",
    )
    digest = nbytes = expected = missing = None
    try:
        data = read_fixed(
            raw / path, json.loads(f["identity"]) if f["identity"] else None
        )
    except (ValueError, OSError) as err:
        state = (
            "missing" if isinstance(err, FileNotFoundError) else "unreadable_or_changed"
        )
        note(state, err)
    else:
        nbytes = len(data)
        digest = hashlib.sha256(data).hexdigest()
        if f["baseline"]:
            hs = "pass" if digest == f["baseline"] else "fail"
        refs = json.loads(f["captures"] or "[]")
        if any(
            r["sha256"] != digest
            or (r["raw_file_id"] is not None and r["raw_file_id"] != f["source_id"])
            for r in refs
        ):
            hs = "fail"
            note("capture_reference", "mismatched digest or source ID")
        try:
            from crypto_pipeline.parallel.writer import strict_json

            obj = strict_json(data)
            parsed = "pass"
            if f["kind"] == "metadata":
                actual = {
                    s["symbol"]: s for s in obj["symbols"] if s.get("symbol") in SYMBOLS
                }
                if set(actual) != set(SYMBOLS):
                    raise ValueError("missing monitored metadata")
                for sym, s in actual.items():
                    if (
                        s["quoteAsset"] != "USDT"
                        or s["contractType"] != "PERPETUAL"
                        or s["baseAsset"] != sym.removesuffix("USDT")
                    ):
                        raise ValueError("metadata native identity")
                stored = src.execute(
                    "SELECT payload_json FROM metadata_sources WHERE id=?",
                    (f["source_id"],),
                ).fetchone()[0]
                if strict_json(stored) != obj:
                    raise ValueError("metadata snapshot values differ")
                meaning = "pass"
            elif (
                f["kind"] == "market"
                and f["interval"] == "5m"
                and f["symbol"] in SYMBOLS
            ):
                if not isinstance(obj, list) or len(obj) != f["n_records"]:
                    raise ValueError("page count or shape")
                if not Path(path).name.startswith(f["symbol"] + "_" + f["ds"] + "_"):
                    raise ValueError("filename and indexed contract/dataset disagree")
                targets = request_scope(c, raw, f)
                observed = set()
                meaning = "pass"
                for i, item in enumerate(obj):
                    key = lex = None
                    detail = ""
                    try:
                        key, fields = oracle(f["ds"], f["symbol"], item)
                        observed.add(key)
                        if targets is not None and key not in targets:
                            result = "outside_request"
                        elif f["ds"] == "klines" and key > f["retrieved"]:
                            result = "unfinished_at_capture"
                        else:
                            row = c.execute(
                                "SELECT owner,fields FROM periods WHERE symbol=? AND ds=? AND market=?",
                                (f["symbol"], f["ds"], key),
                            ).fetchone()
                            if row is None:
                                result = "canonical_absent"
                            else:
                                canonical = json.loads(row["fields"])
                                owned = row["owner"] == f["source_id"]
                                result = (
                                    ("owner_match" if owned else "overlap_match")
                                    if numeric_match(fields, canonical)
                                    else (
                                        "owner_conflict"
                                        if owned
                                        else "overlap_conflict"
                                    )
                                )
                                lex = int(fields == canonical)
                                if result.endswith("conflict"):
                                    detail = packed(
                                        {
                                            k: {"raw": a, "stored": b}
                                            for k, a, b in zip(
                                                FIELDS[f["ds"]], fields, canonical
                                            )
                                            if not numeric_match([a], [b])
                                        }
                                    )
                    except (
                        ValueError,
                        ArithmeticError,
                        KeyError,
                        TypeError,
                        IndexError,
                    ) as err:
                        result = "invalid_member"
                        detail = str(err)
                    if result not in (
                        "owner_match",
                        "overlap_match",
                        "unfinished_at_capture",
                    ):
                        meaning = "fail"
                    c.execute(
                        "INSERT INTO members VALUES(?,?,?,?,?,?,?,?)",
                        (path, i, f["symbol"], f["ds"], key, result, lex, detail),
                    )
                if targets is not None:
                    expected = len(targets)
                    missing = len(targets - observed)
                    scope = "fail" if observed - targets else "pass"
        except (
            ValueError,
            KeyError,
            ArithmeticError,
            TypeError,
            IndexError,
            OSError,
        ) as err:
            if parsed == "unknown":
                parsed = "fail"
            meaning = "fail"
            note("validation", err)
    c.execute(
        """UPDATE files SET physical=?,hash_state=?,digest=?,nbytes=?,parsed=?,meaning=?,scope=?,
              scope_expected=?,scope_missing=?,verified_ms=? WHERE path=?""",
        (
            state,
            hs,
            digest,
            nbytes,
            parsed,
            meaning,
            scope,
            expected,
            missing,
            now(),
            path,
        ),
    )


def summary(c):
    def groups(q):
        return [dict(r) for r in c.execute(q)]

    return dict(
        publication=dict(c.execute("SELECT * FROM publication").fetchone()),
        inventory=groups(
            "SELECT kind,count(*) n,sum(nbytes) bytes FROM files GROUP BY kind"
        ),
        evidence=groups(
            "SELECT kind,physical,hash_state,parsed,meaning,scope,count(*) n FROM files GROUP BY 1,2,3,4,5,6"
        ),
        members=groups("SELECT result,lexical,count(*) n FROM members GROUP BY 1,2"),
        canonical=groups(
            """SELECT ds,count(*) total,sum(EXISTS(SELECT 1 FROM members m JOIN files f ON f.path=m.path WHERE m.symbol=p.symbol AND m.ds=p.ds AND m.market=p.market AND m.result='owner_match' AND f.source_id=p.owner AND f.hash_state='pass')) verified FROM periods p GROUP BY ds"""
        ),
        windows=groups(
            """SELECT w.*,1+(last-first)/300000 expected,(SELECT count(*) FROM periods p WHERE p.symbol=w.symbol AND p.ds=w.ds AND p.bucket BETWEEN first AND last) present FROM windows w"""
        ),
        identical_content=groups(
            "SELECT count(*) duplicate_digest_groups,sum(n-1) duplicate_files FROM (SELECT count(*) n FROM files WHERE digest IS NOT NULL GROUP BY digest HAVING count(*)>1)"
        ),
        scopes=groups(
            "SELECT ds,count(*) pages,sum(scope_expected) expected,sum(scope_missing) omitted FROM files WHERE scope_expected IS NOT NULL GROUP BY ds"
        ),
        notes=groups("SELECT code,detail,count(*) n FROM notes GROUP BY 1,2 LIMIT 40"),
    )


def audit(snapshot, root, out, batch=48, max_batches=None):
    snapshot = snapshot.resolve(strict=True)
    root = root.resolve(strict=True)
    out = out.resolve()
    if out.is_relative_to(root) or out == snapshot or not 1 <= batch <= 256:
        raise ValueError("separate audit output and bounded batch required")
    wal = Path(str(snapshot) + "-wal")
    if wal.exists() and wal.stat().st_size:
        raise ValueError("use a completed SQLite backup, not an active WAL database")
    with snapshot.open("rb") as f:
        sh = hashlib.file_digest(f, "sha256").hexdigest()
    with closing(readonly(snapshot)) as src, closing(sqlite3.connect(out)) as c:
        c.row_factory = sqlite3.Row
        exists = c.execute(
            "SELECT 1 FROM sqlite_master WHERE name='publication'"
        ).fetchone()
        if not exists:
            initialize(c, src, snapshot, root, sh)
        pub = c.execute("SELECT * FROM publication").fetchone()
        if not pub or (pub["rule"], pub["snapshot_hash"], pub["archive"]) != (
            RULE,
            sh,
            str(root),
        ):
            raise ValueError("checkpoint input or rule differs")
        batches = 0
        while not pub["published_ms"]:
            rows = c.execute(
                "SELECT * FROM files WHERE verified_ms IS NULL ORDER BY path LIMIT ?",
                (batch,),
            ).fetchall()
            if not rows:
                with c:
                    c.execute("UPDATE publication SET published_ms=?", (now(),))
                break
            with c:
                for f in rows:
                    inspect(c, src, root / "data/raw", f)
            batches += 1
            if max_batches and batches >= max_batches:
                break
        return summary(c)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("snapshot", "root", "out"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--batch", type=int, default=48)
    parser.add_argument("--max-batches", type=int)
    args = parser.parse_args()
    print(json.dumps(audit(**vars(args)), indent=2))
