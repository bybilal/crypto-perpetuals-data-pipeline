"""A finalized capture is a durable directory containing bytes and their receipt."""

import hashlib
import json
import os
import time
from .journal import alarm, connection, event, fsync_dir, trip
from .model import utc_ms
from ..access_breaker import read as read_breaker


class RequestFailure(Exception):
    def __init__(self, code, reason):
        self.code = code
        super().__init__(reason)


class DigestMismatch(ValueError):
    def __init__(self, observed):
        super().__init__("Capture checksum mismatch")
        self.observed = observed


def finalized(ctx, aid):
    directory = ctx.raw / "v2" / aid
    receipt_path = directory / "receipt.json"
    if directory.is_symlink() or receipt_path.is_symlink():
        raise ValueError("Unexpected capture link")
    with receipt_path.open("rb") as f:
        receipt_bytes = f.read(8193)
    if len(receipt_bytes) > 8192:
        raise ValueError("Receipt exceeds bound")
    receipt = json.loads(receipt_bytes)
    if receipt.get("attempt") != aid or receipt.get("format") != 1:
        raise ValueError("Mismatched capture receipt")
    path = directory / "body.json"
    cap = ctx.limits.response_bytes(receipt["dataset"])
    if (
        path.is_symlink()
        or not 0 <= receipt["bytes"] <= cap
        or path.stat().st_size != receipt["bytes"]
    ):
        raise ValueError("Capture length mismatch")
    with path.open("rb") as f:
        data = f.read(cap + 1)
    if len(data) != receipt["bytes"]:
        raise ValueError("Capture changed during read")
    observed = hashlib.sha256(data).hexdigest()
    if observed != receipt["sha256"]:
        raise DigestMismatch(observed)
    return receipt, path, data


def save_response(ctx, op, aid, task, reply, deadline):
    parent = ctx.raw / "v2"
    cap = ctx.limits.response_bytes(task.dataset)
    stage = parent / ("." + aid)
    final = parent / aid
    stage.mkdir()
    digest = hashlib.sha256()
    length = 0
    complete = True
    with (stage / "body.json").open("xb") as out:
        while True:
            if time.monotonic() >= deadline:
                raise TimeoutError("Body deadline expired")
            chunk = reply.body.read(min(65536, cap - length + 1))
            if not chunk:
                break
            if not isinstance(chunk, bytes) or len(chunk) > min(65536, cap - length + 1):
                raise ValueError("Transport exceeded its read contract")
            if len(chunk) + length > cap:
                complete = False
                chunk = chunk[: cap - length]
            written = out.write(chunk)
            if hasattr(reply.body, "staged"):
                reply.body.staged += written
            if written != len(chunk):
                raise OSError("Partial capture write")
            digest.update(chunk)
            length += len(chunk)
            if not complete:
                break
        out.flush()
        os.fsync(out.fileno())
    # A connection may close cleanly after a syntactically valid JSON prefix.
    # Reply.body is the original byte stream, so compare the wire length before publication.
    declared = [
        str(v).strip() for k, v in reply.headers.items() if str(k).lower() == "content-length"
    ]
    if declared and complete:
        if (
            len(declared) != 1
            or not declared[0].isascii()
            or not declared[0].isdigit()
            or len(declared[0]) > 20
        ):
            raise ConnectionError("Invalid response Content-Length")
        if length != int(declared[0]):
            raise ConnectionError("Response body length differs from Content-Length")
    received = utc_ms()
    receipt = dict(
        format=1,
        attempt=aid,
        operation=op,
        symbol=reply.symbol,
        dataset=reply.dataset,
        received_ms=received,
        market_as_of_ms=ctx.now(),
        bytes=length,
        sha256=digest.hexdigest(),
        complete=complete,
        status=reply.status,
    )
    if hasattr(reply.body, "qualify"):
        reply.body.qualify(ctx, task, receipt, stage / "body.json")
    if reply.replay_source is not None:
        original = reply.replay_source
        if original["sha256"] != receipt["sha256"] or not complete:
            raise ValueError("Replay input differs from its indexed original")
        receipt["replay_source"] = original
        receipt["market_as_of_ms"] = original["retrieved_at_ms"]
    with (stage / "receipt.json").open("x") as f:
        json.dump(receipt, f)
        f.flush()
        os.fsync(f.fileno())
    fsync_dir(stage)
    ctx.hook("before_finalize", task, aid)
    stage.rename(final)
    fsync_dir(parent)
    ctx.hook("after_finalize", task, aid)
    with connection(ctx.ops, write=True, timeout=1) as c:
        c.execute(
            "UPDATE attempts SET state='captured',code=?,received=?,path=?,digest=?,bytes=? WHERE id=?",
            (
                reply.status,
                received,
                (final / "body.json").relative_to(ctx.root).as_posix(),
                receipt["sha256"],
                length,
                aid,
            ),
        )
        c.execute(
            "UPDATE tasks SET state='captured' WHERE id=(SELECT task FROM attempts WHERE id=?)",
            (aid,),
        )
        event(c, op, aid, "capture_ack", bytes=length, complete=complete)
    ctx.hook("after_handoff", task, aid)


def fetch(ctx, op, aid, task):
    reply = None
    try:
        with connection(ctx.ops) as c:
            queued = c.execute(
                "SELECT t.queued FROM tasks t JOIN attempts a ON t.id=a.task WHERE a.id=?", (aid,)
            ).fetchone()[0]
        deadline = time.monotonic() + min(
            ctx.limits.io_seconds, max(0, ctx.limits.task_seconds - (utc_ms() - queued) / 1000)
        )
        ctx.hook("transport_handoff", task, aid)
        started = time.monotonic()
        with connection(ctx.ops, write=True, timeout=1) as c:
            stop = c.execute("SELECT stop FROM config").fetchone()[0]
            closed = (
                stop
                or ctx.stop_signal.is_set()
                or (ctx.ops.parent / "evidence-stop").exists()
                or not ctx.breaker.exists()
                or read_breaker(ctx.breaker)["suspended"]
            )
            if closed or time.monotonic() >= deadline:
                outcome = "stopped" if closed else "deferred"
                c.execute("UPDATE attempts SET state=?,reserved=0 WHERE id=?", (outcome, aid))
                c.execute(
                    "UPDATE tasks SET state=? WHERE id=(SELECT task FROM attempts WHERE id=?)",
                    (outcome, aid),
                )
                event(c, op, aid, "handoff_withheld", outcome=outcome)
                return
            event(c, op, aid, "transport_started")
        reply = ctx.transport(task, deadline, aid)
        provider_ms = round((time.monotonic() - started) * 1000, 3)
        if reply.status in (401, 403, 418, 429, 451):
            trip(ctx, op, aid, reply.status)
        with connection(ctx.ops, write=True, timeout=1) as c:
            event(c, op, aid, "response_headers", status=reply.status)
        header = {str(k).lower(): v for k, v in reply.headers.items()}
        if "x-mbx-used-weight-1m" in header:
            used = int(header["x-mbx-used-weight-1m"])
            if used < 0:
                raise ValueError("Invalid provider weight")
            with connection(ctx.ops, write=True, timeout=1) as c:
                now = ctx.quota_clock()
                c.execute("INSERT INTO weight_readings VALUES(?,?)", (now, used))
                c.execute("UPDATE config SET floor_weight=?,floor_at=?", (used, now))
                event(c, op, aid, "weight_observed", weight=used)
        if reply.status != 200:
            raise RequestFailure(reply.status, "provider_response")
        started = time.monotonic()
        save_response(ctx, op, aid, task, reply, deadline)
        with connection(ctx.ops, write=True) as c:
            event(
                c,
                op,
                aid,
                "transport_timing",
                provider_ms=provider_ms,
                capture_fsync_ms=round((time.monotonic() - started) * 1000, 3),
            )
    except (RequestFailure, TimeoutError, ConnectionError) as error:
        code = getattr(error, "code", None)
        with connection(ctx.ops, write=True, timeout=1) as c:
            r = c.execute("SELECT task,number FROM attempts WHERE id=?", (aid,)).fetchone()
            from .control import retry_policy

            hint = (
                next((v for k, v in reply.headers.items() if k.lower() == "retry-after"), None)
                if reply
                else None
            )
            policy = retry_policy(
                code,
                error,
                r["number"],
                1 if task.dataset == "metadata" else ctx.limits.attempts,
                ctx.limits.retry_ms,
                aid,
                hint,
                utc_ms(),
            )
            retry = (
                policy["disposition"] == "retry" and not (ctx.ops.parent / "evidence-stop").exists()
            )
            later = ctx.quota_clock() + policy["delay_ms"]
            c.execute(
                "UPDATE attempts SET state='request_failed',code=?,reason=?,reserved=0 WHERE id=?",
                (code, type(error).__name__, aid),
            )
            c.execute(
                "UPDATE tasks SET state=?,eligible=? WHERE id=?",
                ("retry" if retry else "failed", later, r["task"]),
            )
            event(
                c,
                op,
                aid,
                "request_failed",
                status=code,
                error_type=type(error).__name__,
                detail=str(error)[:180],
                **policy,
                retry_at=later if retry or policy["disposition"] == "deferred_guidance" else None,
                retry_after=str(reply.headers.get("Retry-After", ""))[:30] if reply else None,
            )
    except Exception as error:
        # A directory may already be final even if recording its handoff failed.
        ctx.stop_signal.set()
        try:
            alarm(ctx, "capture or receipt evidence failed")
        except OSError:
            pass  # Attempt a second, SQLite-backed stop if the filesystem evidence failed.
        with connection(ctx.ops, write=True, timeout=1) as c:
            c.execute(
                "UPDATE config SET stop='capture evidence unavailable',generation=generation+1,stopped_ms=? WHERE id=1 AND stop IS NULL",
                (utc_ms(),),
            )
            c.execute(
                "UPDATE attempts SET state='evidence_unknown',reason=?,reserved=0 WHERE id=?",
                (type(error).__name__, aid),
            )
            c.execute(
                "UPDATE tasks SET state='evidence_unknown' WHERE id=(SELECT task FROM attempts WHERE id=?)",
                (aid,),
            )
            event(
                c, op, aid, "evidence_unknown", error=type(error).__name__, detail=str(error)[:180]
            )
    finally:
        if reply is not None:
            reply.body.close()
        with connection(ctx.ops, write=True) as c:
            c.execute(
                """UPDATE episodes SET drained=coalesce(drained,?) WHERE resume IS NULL
                         AND NOT EXISTS(SELECT 1 FROM attempts WHERE state='admitted')""",
                (utc_ms(),),
            )
