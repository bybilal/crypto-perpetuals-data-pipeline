"""Operator intent, live-operation arbitration and bounded retry evidence in the laboratory."""

import hashlib
import shutil
import time
from datetime import timezone
from email.utils import parsedate_to_datetime
from .journal import connection, event
from .model import utc_ms

SCHEMA = """
CREATE TABLE IF NOT EXISTS episodes(id TEXT PRIMARY KEY, requested INTEGER NOT NULL,effective INTEGER NOT NULL,drained INTEGER,resume INTEGER,first_fresh TEXT,reason TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS one_pause ON episodes((1)) WHERE resume IS NULL;
CREATE TABLE IF NOT EXISTS episode_ops(episode TEXT REFERENCES episodes(id),op TEXT,role TEXT,PRIMARY KEY(episode,op,role));
CREATE TABLE IF NOT EXISTS active_local(op TEXT PRIMARY KEY,started INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS dispatch_leases(op TEXT PRIMARY KEY,until_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS global_candidates ON tasks(state,eligible,kind,first_end);
"""
POLICY = "bounded-transient/1"
DISK_FLOOR = 64 * 1024**2


def disk_ok(ctx):
    return shutil.disk_usage(ctx.root).free >= DISK_FLOOR


def counts(c):
    network, writer = c.execute("""SELECT count(*) FILTER(WHERE state='admitted'),
        count(*) FILTER(WHERE state IN ('captured','validated')) FROM attempts""").fetchone()
    return dict(
        network=network,
        writer=writer,
        repair=c.execute("SELECT count(*) FROM active_local").fetchone()[0],
    )


def pause(ctx, identity, reason=None, wait_ms=150):
    if (
        not isinstance(identity, str)
        or not 1 <= len(identity) <= 80
        or not 0 <= wait_ms <= 2000
        or (reason and len(reason) > 180)
    ):
        raise ValueError("Invalid pause request")
    requested = utc_ms()
    with connection(ctx.ops, write=True) as c:
        old = c.execute("SELECT * FROM episodes WHERE id=?", (identity,)).fetchone()
        if old and (old["reason"] != reason or old["resume"] is not None):
            raise ValueError("Conflicting or closed pause identity")
        if not old:
            if c.execute("SELECT 1 FROM episodes WHERE resume IS NULL").fetchone():
                raise ValueError("Another pause is effective")
            c.execute(
                "INSERT INTO episodes(id,requested,effective,reason) VALUES(?,?,?,?)",
                (identity, requested, utc_ms(), reason),
            )
            c.execute(
                "INSERT INTO episode_ops SELECT ?,id,'interrupted' FROM operations WHERE status='running'",
                (identity,),
            )
            event(c, identity, None, "operator_pause")
    until = time.monotonic() + wait_ms / 1000
    while True:
        with connection(ctx.ops, write=True) as c:
            left = counts(c)
            if not left["network"]:
                c.execute(
                    "UPDATE episodes SET drained=coalesce(drained,?) WHERE id=?",
                    (utc_ms(), identity),
                )
        if not any(left.values()) or time.monotonic() >= until:
            return dict(episode=identity, remaining=left, drained=not any(left.values()))
        time.sleep(0.008)


def resume(ctx, identity):
    with connection(ctx.ops, write=True) as c:
        row = c.execute("SELECT * FROM episodes WHERE id=?", (identity,)).fetchone()
        if not row:
            raise ValueError("Unknown episode")
        if not row["resume"]:
            left = counts(c)
            if any(left.values()):
                raise ValueError("Admitted work still needs review or drain")
            now = utc_ms()
            c.execute(
                "UPDATE episodes SET drained=coalesce(drained,?),resume=? WHERE id=?",
                (now, now, identity),
            )
            event(c, identity, None, "operator_resume")
        return dict(c.execute("SELECT * FROM episodes WHERE id=?", (identity,)).fetchone())


def retry_policy(code, exc, number, limit, base, attempt, hint, utc):
    category = (
        ("timeout" if isinstance(exc, TimeoutError) else "network")
        if code is None
        else (
            "provider_stop"
            if code in (401, 403, 418, 429, 451)
            else "transient_http"
            if code in (500, 502, 503, 504)
            else "terminal_http"
        )
    )
    jitter = int(hashlib.sha256(attempt.encode()).hexdigest()[:8], 16) % (base // 4 + 1)
    delay = min(60000, base * (2 ** (number - 1)) + jitter)
    guidance = None
    if hint:
        try:
            value = str(hint).strip()
            if value.isascii() and value.isdecimal() and len(value) <= 10:
                guidance = int(value) * 1000
            else:
                stamp = parsedate_to_datetime(value)
                if stamp.tzinfo is None:
                    stamp = stamp.replace(tzinfo=timezone.utc)
                guidance = max(0, int(stamp.timestamp() * 1000) - utc)
        except (TypeError, ValueError, OverflowError):
            pass
    if guidance is not None:
        delay = max(delay, guidance)
    disposition = (
        "stopped"
        if category == "provider_stop"
        else "terminal"
        if category == "terminal_http"
        else "exhausted"
        if number >= limit
        else "deferred_guidance"
        if delay > 60000
        else "retry"
    )
    return dict(
        classification=category,
        disposition=disposition,
        delay_ms=delay,
        budget=limit,
        number=number,
        guidance_ms=guidance,
        policy=POLICY,
    )
