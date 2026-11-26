"""Durable single-slot canary. Regular collection stays paused throughout its lifetime."""

import argparse
from collections import Counter
from contextlib import closing, ExitStack
from dataclasses import dataclass
import fcntl
import hashlib
import json
import os
from pathlib import Path
import plistlib
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import datetime

from .. import access_breaker
from ..locking import pipeline_lock
from . import journal as j
from .engine import run
from .http_adapter import Transport, MARKET_CAP, META_CAP, SYMBOLS
from .model import Context, Instrument, Limits, STEP, Task, utc_ms

RESERVE = 4 * 1024**3
ALLOWANCE = 32 * 1024**2
OI_GRACE_MS = 600_000
CHECK_CLOCK_TOLERANCE_MS = 5_000
# A deployment binds this constant to a reviewed installation. A public checkout
# carries no host identity, so its commands cannot target a production store.
PRODUCTION: Path | None = None


def production_root():
    if PRODUCTION is None:
        raise ValueError("No reviewed production installation is bound to this distribution")
    return PRODUCTION


LIMITS = Limits(
    workers=1,
    slots=2,
    attempts=1,
    body_bytes=MARKET_CAP,
    metadata_bytes=META_CAP,
    ready_bytes=META_CAP + 384 * 1024,
    io_seconds=3,
    task_seconds=20,
    admission_seconds=20,
    drain_seconds=5,
    max_tasks=5,
)
TABLE = """CREATE TABLE IF NOT EXISTS slot(token TEXT PRIMARY KEY,t INTEGER UNIQUE,plan TEXT,state TEXT,start INTEGER,finish INTEGER,
    result TEXT,free INTEGER,prior TEXT,restored INTEGER);
CREATE UNIQUE INDEX IF NOT EXISTS one_open_grant ON slot((1)) WHERE restored IS NULL;
CREATE TABLE IF NOT EXISTS prechecks(token TEXT PRIMARY KEY,state TEXT,result TEXT);
CREATE TABLE IF NOT EXISTS wires(token TEXT,aid TEXT UNIQUE,route TEXT,cap INTEGER,at INTEGER,PRIMARY KEY(token,route));"""


def targets(slot):
    last = slot // STEP * STEP
    tasks = []
    for sym in SYMBOLS:
        for ds in ("oi", "klines"):
            end = (slot - OI_GRACE_MS) // STEP * STEP if ds == "oi" else last
            tasks.append(Task(sym, ds, tuple(range(end - 24 * STEP, end + STEP, STEP))))
    return [*tasks, Task("exchange", "metadata", (), "metadata")]


def db_file(root):
    return root / "data/db/market_data.sqlite3"


def ledger(root):
    return root / "data/state/one-slot.sqlite3"


def marker(root):
    return root / "data/state/operator-paused"


def incident(root):
    return root / "data/state/binance-access.json"


def available(root):
    return shutil.disk_usage(root).free


def storage(root, attempts=()):
    def size(file):
        try:
            return file.stat().st_size
        except FileNotFoundError:
            return 0

    files = {}
    for name, path in (
        ("canonical", db_file(root)),
        ("dispatch", root / "data/state/dispatch.sqlite3"),
        ("guard", ledger(root)),
    ):
        for suffix in ("", "-wal", "-shm", "-journal"):
            files[name + suffix] = size(Path(str(path) + suffix))
    for name in ("body.json", "receipt.json"):
        files[name] = sum(
            size(root / "data/raw/v2" / dirname / name)
            for aid in attempts
            for dirname in (aid, "." + aid)
        )
    return files


def disk_check(root, baseline):
    current = available(root)
    if current < RESERVE + ALLOWANCE or baseline - current >= ALLOWANCE:
        raise RuntimeError("disk reserve or incremental operating allowance reached")
    return current


def revision():
    repo = Path(__file__).resolve().parents[3]

    def git(*args):
        return subprocess.check_output(
            ["git", "-C", str(repo), *args], text=True
        ).strip()

    if git("status", "--porcelain", "--untracked-files=normal"):
        raise ValueError("candidate checkout is dirty")
    return git("rev-parse", "HEAD")


def logical_digest(db):
    # Stream normalized SQLite dump records from one read transaction. Includes DDL and data.
    digest = hashlib.sha256()
    with closing(
        sqlite3.connect(db.resolve(strict=True).as_uri() + "?mode=ro", uri=True)
    ) as c:
        c.execute("PRAGMA query_only=ON")
        c.execute("BEGIN")
        digest.update(str(c.execute("PRAGMA user_version").fetchone()[0]).encode())
        for statement in c.iterdump():
            data = statement.encode()
            digest.update(len(data).to_bytes(8, "big"))
            digest.update(data)
    return digest.hexdigest()


def binding(root, environment, pin):
    if environment == "production":
        if root.resolve() != PRODUCTION or pin != revision():
            raise ValueError("production revision or path mismatch")
    elif environment == "lab":
        outer = Path(os.environ.get("ENGINE_LAB_ROOT", "/nonexistent")).resolve()
        if (
            os.environ.get("ENGINE_LAB_GUARDED") != "1"
            or not (outer / ".engine-lab").is_file()
            or not root.resolve().is_relative_to(outer)
        ):
            raise ValueError("explicit isolated laboratory required")
    else:
        raise ValueError("unknown environment")


def check_backup(path, root):
    path = path.resolve(strict=True)
    if path == db_file(root).resolve() or path.stat().st_size == 0:
        raise ValueError("separate consistent backup required")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as c:
        if (
            c.execute("PRAGMA integrity_check").fetchall() != [("ok",)]
            or c.execute("PRAGMA foreign_key_check").fetchone()
        ):
            raise ValueError("backup integrity failed")
        if c.execute("PRAGMA user_version").fetchone()[0] != 4:
            raise ValueError("unexpected backup core version")
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def arm(root, token, slot, pin, backup, *, environment, now=utc_ms):
    binding(root, environment, pin)
    if (
        slot % STEP != 60000
        or token.startswith("manifest-v1-")
        or not re.fullmatch("[A-Za-z0-9-]{8,72}", token)
        or not re.fullmatch("[0-9a-f]{40}", pin)
    ):
        raise ValueError("invalid token, full revision or UTC calendar slot")
    if not marker(root).is_file():
        raise ValueError("recurring pause marker required")
    with pipeline_lock(db_file(root)):
        digest = check_backup(backup, root)
        free = disk_check(root, available(root))
        plan = json.dumps(
            dict(
                root=str(root.resolve()),
                environment=environment,
                revision=pin,
                t=slot,
                token=token,
                symbols=SYMBOLS,
                targets=[(t.symbol, t.dataset, t.targets) for t in targets(slot)],
                limits=vars(LIMITS),
                reserve=RESERVE,
                increment=ALLOWANCE,
                backup=str(backup.resolve()),
                backup_sha256=digest,
            ),
            sort_keys=True,
        )
        with j.connection(ledger(root)) as c:
            c.executescript(TABLE)
            c.execute("BEGIN IMMEDIATE")
            previous = c.execute(
                "SELECT plan,state FROM slot WHERE token=?", (token,)
            ).fetchone()
            if previous:
                if plan != previous["plan"]:
                    raise ValueError("conflicting one-slot token")
                return previous["state"]
            if logical_digest(backup) != logical_digest(db_file(root)):
                raise ValueError("backup differs from the paused database")
            if slot <= now():
                raise ValueError("arm a future slot")
            prior = access_breaker.read(incident(root))
            if not prior["suspended"]:
                raise ValueError(
                    "archive the existing provider stop before any clearance"
                )
            c.execute(
                "INSERT INTO slot(token,t,plan,state,free,prior) VALUES(?,?,?,'armed',?,?)",
                (token, slot, plan, free, json.dumps(prior, sort_keys=True)),
            )
            c.commit()
    return "armed"


def validate_precheck(payload, receipt):
    """Validate only the latest-row activation check, against its recorded start."""
    from ..normalization import normalize_oi

    receipt["payload_validity"] = "fail"
    if (
        not isinstance(payload, list)
        or len(payload) != 1
        or not isinstance(payload[0], dict)
    ):
        raise ValueError("expected exactly one BTCUSDT OI object")
    record = payload[0]
    receipt["identity"] = "pass" if record.get("symbol") == "BTCUSDT" else "fail"
    if receipt["identity"] != "pass":
        raise ValueError("wrong OI symbol")
    timestamp = record.get("timestamp")
    if type(timestamp) is not int or timestamp <= 0:
        raise ValueError("source timestamp must be a positive JSON integer")
    normalize_oi(record, "BTCUSDT")
    receipt.update(payload_validity="pass", source_timestamp_ms=timestamp)
    receipt["alignment"] = "off_grid" if timestamp % STEP else "aligned"
    earliest, latest = receipt["earliest_ms"], receipt["latest_ms"]
    receipt["time_state"] = (
        "stale"
        if timestamp < earliest
        else "future"
        if timestamp > latest
        else "in_window"
    )
    if receipt["alignment"] != "aligned" or receipt["time_state"] != "in_window":
        raise ValueError(
            "OI timestamp: " + receipt["alignment"] + ", " + receipt["time_state"]
        )


def precheck(root, token, pin, *, environment, loopback=None, now=utc_ms):
    from .writer import strict_json

    binding(root, environment, pin)
    if (environment == "lab") != (loopback is not None):
        raise ValueError("precheck transport binding mismatch")
    with pipeline_lock(db_file(root)):
        with j.connection(ledger(root), write=True) as c:
            row = c.execute("SELECT * FROM slot WHERE token=?", (token,)).fetchone()
            if not row:
                raise ValueError("unknown grant")
            plan = json.loads(row["plan"])
            if (plan["root"], plan["revision"], plan["environment"]) != (
                str(root.resolve()),
                pin,
                environment,
            ):
                raise ValueError("precheck seal mismatch")
            if (
                row["state"] != "armed"
                or row["restored"] is not None
                or now() >= row["t"]
                or not marker(root).is_file()
            ):
                raise ValueError("precheck is outside the sealed grant")
            if access_breaker.read(incident(root)) != json.loads(row["prior"]):
                raise ValueError("provider incident changed")
            if c.execute(
                "SELECT state FROM prechecks WHERE token=?", (token,)
            ).fetchone():
                raise ValueError("precheck already claimed; inspect evidence")
            c.execute("INSERT INTO prechecks VALUES(?,'claimed',NULL)", (token,))
        started = now()
        evidence = dict(
            started_ms=started,
            physical_starts=0,
            http_available=None,
            payload_validity="unknown",
            identity="unknown",
            alignment="unknown",
            time_state="unknown",
            earliest_ms=started - OI_GRACE_MS - STEP - CHECK_CLOCK_TOLERANCE_MS,
            latest_ms=started + CHECK_CLOCK_TOLERANCE_MS,
        )

        def record(aid, kind, **info):
            if kind == "http_start":
                evidence["physical_starts"] += 1
            if kind == "http_account" and info.get("status") is not None:
                evidence["http_status"] = info["status"]
                evidence["http_available"] = info["status"] == 200
            evidence[kind] = info
            with j.connection(ledger(root), write=True) as c:
                c.execute(
                    "UPDATE prechecks SET result=? WHERE token=?",
                    (json.dumps(evidence), token),
                )

        response = None
        outcome = "failed"
        try:
            response = Transport(record, loopback).check(time.monotonic() + 3, token)
            evidence["http_status"] = response.status
            evidence["http_available"] = response.status == 200
            if response.status != 200:
                raise ValueError("provider returned HTTP " + str(response.status))
            parts = []
            while block := response.body.read(8192):
                parts.append(block)
            body = b"".join(parts)
            evidence["response_sha256"] = hashlib.sha256(body).hexdigest()
            evidence["payload_validity"] = "fail"
            payload = strict_json(body)
            validate_precheck(payload, evidence)
            evidence["response"] = payload
            outcome = "passed"
        except (OSError, ValueError, KeyError, TypeError, ArithmeticError) as error:
            evidence["error"] = str(error)[:180]
        finally:
            if response:
                response.body.close()
        evidence["finished_ms"] = now()
        evidence["disposition"] = outcome
        with j.connection(ledger(root), write=True) as c:
            c.execute(
                "UPDATE prechecks SET state=?,result=? WHERE token=?",
                (outcome, json.dumps(evidence), token),
            )
        return {"status": outcome, **evidence}


@dataclass(frozen=True)
class CanaryContext(Context):
    environment: str = "lab"
    drained: object = None
    workers_started: object = None
    admission_until: float = 0
    drain_until: float = 0

    def __post_init__(self):
        if self.environment == "lab":
            super().__post_init__()
        elif (
            self.environment != "production"
            or self.root.resolve() != PRODUCTION
            or not marker(self.root).is_file()
        ):
            raise ValueError("unapproved canary destination")


def overdue(root, token, at):
    with j.connection(ledger(root), write=True) as c:
        c.execute(
            "UPDATE slot SET state='unresolved',finish=?,result='T+30 review required' WHERE token=? AND state='claimed' AND t+30000<=?",
            (at, token, at),
        )


def dispatch(
    root, token, pin, *, environment, loopback=None, now=utc_ms, hook=lambda *a: None
):
    binding(root, environment, pin)
    if (environment == "lab") != (loopback is not None):
        raise ValueError(
            "laboratory requires loopback, production requires fixed TLS host"
        )
    db = db_file(root)
    with ExitStack() as held:
        try:
            held.enter_context(pipeline_lock(db))
        except RuntimeError:
            with j.connection(ledger(root), write=True) as c:
                row = c.execute("SELECT * FROM slot WHERE token=?", (token,)).fetchone()
                if not row:
                    raise ValueError("unknown grant")
                plan = json.loads(row["plan"])
                if (plan["root"], plan["environment"], plan["revision"]) != (
                    str(root.resolve()),
                    environment,
                    pin,
                ):
                    raise ValueError("grant binding mismatch")
                if row["state"] == "armed" and now() >= row["t"]:
                    c.execute(
                        "UPDATE slot SET state='withheld',start=?,result='collector lock busy' WHERE token=?",
                        (now(), token),
                    )
            return {"status": "withheld", "reason": "collector lock busy"}
        with j.connection(ledger(root), write=True) as c:
            row = c.execute("SELECT * FROM slot WHERE token=?", (token,)).fetchone()
            if not row:
                raise ValueError("unknown grant")
            plan = json.loads(row["plan"])
            if (plan["root"], plan["environment"], plan["revision"]) != (
                str(root.resolve()),
                environment,
                pin,
            ):
                raise ValueError("grant binding mismatch")
            if row["state"] != "armed" or row["restored"] is not None:
                return {"status": "no_dispatch", "previous": row["state"]}
            launched = now()
            slot = row["t"]
            if launched < slot:
                return {"status": "early_no_dispatch"}
            if launched >= slot + 20000:
                c.execute(
                    "UPDATE slot SET state='expired',start=? WHERE token=?",
                    (launched, token),
                )
                return {"status": "expired"}
            prior = json.loads(row["prior"])
            breaker = access_breaker.read(incident(root))
            test = c.execute(
                "SELECT state FROM prechecks WHERE token=?", (token,)
            ).fetchone()
            if (
                not test
                or test[0] != "passed"
                or not marker(root).is_file()
                or not incident(root).is_file()
                or breaker["suspended"]
                or not breaker.get("cleared_run_id")
                or any(
                    breaker.get(k) != v
                    for k, v in prior.items()
                    if k not in ("suspended", "cleared_at", "cleared_run_id")
                )
            ):
                c.execute(
                    "UPDATE slot SET state='withheld',start=? WHERE token=?",
                    (launched, token),
                )
                return {"status": "withheld"}
            try:
                disk_check(root, row["free"])
            except RuntimeError:
                c.execute(
                    "UPDATE slot SET state='withheld',start=?,result='disk floor' WHERE token=?",
                    (launched, token),
                )
                return {"status": "withheld", "reason": "disk floor"}
            c.execute(
                "UPDATE slot SET state='claimed',start=? WHERE token=?",
                (launched, token),
            )
        before = storage(root)
        # This transaction is durable before journal initialization, DNS, or any request.
        hook("claimed", None, token)
        cutoff = time.monotonic() + (slot + 20000 - launched) / 1000
        drained = threading.Event()

        def account(aid, kind, **detail):
            if kind == "http_start":
                with j.connection(ledger(root), write=True) as c:
                    if (
                        now() >= slot + 20000
                        or time.monotonic() >= cutoff
                        or not marker(root).is_file()
                        or access_breaker.read(incident(root))["suspended"]
                    ):
                        raise ConnectionError("physical start withheld at handoff")
                    disk_check(root, row["free"])
                    with j.connection(ctx.ops) as q:
                        attempt = q.execute(
                            "SELECT t.op,t.symbol,t.ds,a.state FROM attempts a JOIN tasks t ON t.id=a.task WHERE a.id=?",
                            (aid,),
                        ).fetchone()
                    if (
                        not attempt
                        or attempt["op"] != token
                        or attempt["state"] != "admitted"
                    ):
                        raise ValueError("physical request lacks live admission")
                    route = attempt["symbol"] + "/" + attempt["ds"]
                    cap = META_CAP if attempt["ds"] == "metadata" else MARKET_CAP
                    if detail["cap"] != cap:
                        raise ValueError("reservation mismatch")
                    c.execute(
                        "INSERT INTO wires VALUES(?,?,?,?,?)",
                        (token, aid, route, cap, now()),
                    )
                    count, total = c.execute(
                        "SELECT count(*),sum(cap) FROM wires WHERE token=?", (token,)
                    ).fetchone()
                    if count > 5 or total > 4 * MARKET_CAP + META_CAP:
                        raise ValueError("sealed request or byte budget exceeded")
            with j.connection(ctx.ops, write=True) as c:
                j.event(c, token, aid, kind, **detail)

        instruments = tuple(
            Instrument(s, s.removesuffix("USDT"), "USDT", 0) for s in SYMBOLS
        )
        ctx = CanaryContext(
            root,
            instruments,
            Transport(account, loopback),
            LIMITS,
            now=now,
            hook=hook,
            environment=environment,
            drained=drained,
            workers_started=threading.Event(),
            admission_until=cutoff,
            drain_until=cutoff + 5,
        )
        watchdog = threading.Timer(
            max(0, cutoff + 10 - time.monotonic()),
            overdue,
            args=(root, token, slot + 30000),
        )
        watchdog.daemon = True
        watchdog.start()
        try:
            j.initialize(ctx)
            result = run(ctx, token, targets(slot))
            if result["status"] in ("active_claim", "duplicate"):
                with j.connection(ledger(root), write=True) as c:
                    c.execute(
                        "UPDATE slot SET state='unresolved',finish=?,result=? WHERE token=?",
                        (now(), json.dumps(result), token),
                    )
                return {"outcome": "unresolved", **result}
            with j.connection(ctx.ops) as ops, j.connection(db) as core:
                result["physical_starts"] = ops.execute(
                    "SELECT count(*) FROM events WHERE op=? AND kind='http_start'",
                    (token,),
                ).fetchone()[0]
                result["target_members"] = ops.execute(
                    "SELECT count(DISTINCT t.symbol||':'||t.ds||':'||m.cover_ms) FROM members m JOIN attempts a ON a.id=m.attempt JOIN tasks t ON t.id=a.task WHERE t.op=? AND m.valid=1",
                    (token,),
                ).fetchone()[0]
                acknowledged = {
                    r[0]
                    for r in ops.execute(
                        "SELECT attempt FROM events WHERE op=? AND kind IN ('write_ack','readback_ack')",
                        (token,),
                    )
                }
                dispositions = Counter(
                    d[1]
                    for r in core.execute(
                        "SELECT dispositions,attempt FROM v2_capture_commits WHERE operation=?",
                        (token,),
                    )
                    if r[1] in acknowledged
                    for d in json.loads(r[0])
                )
                result["readback_dispositions"] = dict(dispositions)
            with j.connection(ctx.ops) as ops:
                from .control import counts

                result["outstanding_at_disposition"] = counts(ops)
                aids = [
                    r[0]
                    for r in ops.execute(
                        "SELECT a.id FROM attempts a JOIN tasks t ON t.id=a.task WHERE t.op=?",
                        (token,),
                    )
                ]
                result["transport_accounts"] = [
                    json.loads(r[0])
                    for r in ops.execute(
                        "SELECT detail FROM events WHERE op=? AND kind='http_account'",
                        (token,),
                    )
                ]
            after = storage(root, aids)
            result["file_growth"] = {k: after[k] - before[k] for k in after}
            result["measurement"] = (
                "file lengths at disposition; volume free-space delta includes all filesystem actors"
            )
            result["admission_closed"] = True
            result["workers_drained"] = drained.is_set()
            result["net_volume_growth"] = row["free"] - available(root)
            healthy = sum(dispositions[k] for k in ("inserted", "matching"))
            outcome = (
                "unresolved"
                if not drained.is_set()
                or result["tasks"].get("integrity_failed")
                or result["status"] == "pending_review"
                or result["net_volume_growth"] >= ALLOWANCE
                else "success"
                if healthy == 100 and result["status"] == "complete"
                else "safe_partial"
                if healthy
                else "failed"
            )
            with j.connection(ledger(root), write=True) as c:
                if (
                    c.execute(
                        "SELECT state FROM slot WHERE token=?", (token,)
                    ).fetchone()[0]
                    == "unresolved"
                ):
                    outcome = "unresolved"
                c.execute(
                    "UPDATE slot SET state=?,finish=?,result=? WHERE token=?",
                    (outcome, now(), json.dumps(result), token),
                )
            return {"outcome": outcome, **result}
        except Exception as error:
            with j.connection(ledger(root), write=True) as c:
                c.execute(
                    "UPDATE slot SET state='unresolved',finish=?,result=? WHERE token=?",
                    (now(), type(error).__name__, token),
                )
            raise
        finally:
            watchdog.cancel()
            if ctx.workers_started.is_set() and not drained.is_set():
                drained.wait()  # Existing workers retain the stable collector lock, including on errors.


def restore(root, token):
    """Seal grant first. A cleanup failure leaves no eligibility. Retain any newer incident."""
    with pipeline_lock(db_file(root)), j.connection(ledger(root), write=True) as c:
        row = c.execute("SELECT * FROM slot WHERE token=?", (token,)).fetchone()
        if not row:
            raise ValueError("unknown grant")
        c.execute(
            "UPDATE slot SET state=CASE WHEN state='armed' THEN 'cancelled' WHEN state='claimed' THEN 'unresolved' ELSE state END WHERE token=?",
            (token,),
        )
        c.commit()
        if not marker(root).is_file():
            raise RuntimeError("regular pause marker missing; review required")
        p = incident(root)
        with p.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            prior = json.loads(row["prior"])
            current = access_breaker.read(p)
            if not current["suspended"]:
                if (
                    not p.is_file()
                    or current.get("first_detected_at") != prior["first_detected_at"]
                ):
                    raise RuntimeError("unexpected breaker lineage")
                access_breaker.save(prior, p)
        c.execute(
            "UPDATE slot SET restored=coalesce(restored,?) WHERE token=?",
            (utc_ms(), token),
        )
        return access_breaker.read(p)


def launch_plist(root, token, slot, pin):
    dt = datetime.fromtimestamp(slot / 1000).astimezone()
    return plistlib.dumps(
        {
            "Label": "com.crypto-pipeline.one-slot." + token,
            "RunAtLoad": False,
            "KeepAlive": False,
            "StartCalendarInterval": {
                "Month": dt.month,
                "Day": dt.day,
                "Hour": dt.hour,
                "Minute": dt.minute,
            },
            "ProgramArguments": [
                sys.executable,
                "-m",
                "crypto_pipeline.parallel.one_slot",
                "launch",
                token,
                "--pin",
                pin,
            ],
            "EnvironmentVariables": {
                "PYTHONPATH": str(Path(__file__).resolve().parents[2]),
                "PYTHONDONTWRITEBYTECODE": "1",
                "CRYPTO_PIPELINE_ROOT": str(root),
            },
        }
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "action", choices=["arm", "check", "launch", "restore", "plist", "status"]
    )
    p.add_argument("token")
    p.add_argument("--pin", required=True)
    p.add_argument("--slot", type=int)
    p.add_argument("--backup", type=Path)
    a = p.parse_args()
    root = production_root()
    if a.pin != revision():
        p.error("candidate revision differs")
    if a.action == "arm":
        if a.slot is None or a.backup is None:
            p.error("arm requires --slot and --backup")
        print(
            arm(root, a.token, a.slot, a.pin, a.backup, environment="production")
        )
    elif a.action == "check":
        result = precheck(root, a.token, a.pin, environment="production")
        print(json.dumps(result))
        if result["status"] != "passed":
            raise SystemExit(1)
    elif a.action == "launch":
        print(
            json.dumps(dispatch(root, a.token, a.pin, environment="production"))
        )
    elif a.action == "restore":
        print(json.dumps(restore(root, a.token)))
    elif a.action == "plist":
        with j.connection(ledger(root)) as c:
            r = c.execute(
                "SELECT t,plan FROM slot WHERE token=?", (a.token,)
            ).fetchone()
        if not r or json.loads(r["plan"])["revision"] != a.pin:
            p.error("no matching sealed slot")
        sys.stdout.buffer.write(launch_plist(root, a.token, r["t"], a.pin))
    else:
        with closing(
            sqlite3.connect(
                ledger(root).resolve(strict=True).as_uri() + "?mode=ro", uri=True
            )
        ) as c:
            print(
                c.execute(
                    "SELECT state,start,finish,result,restored FROM slot WHERE token=?",
                    (a.token,),
                ).fetchone()
            )


if __name__ == "__main__":
    main()
