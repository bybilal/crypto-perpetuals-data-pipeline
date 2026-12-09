"""Inspect or settle a dead local writer using its lock, retained bytes and commit receipts."""

from contextlib import ExitStack
from hashlib import sha256
import json
from . import journal as j
from .capture import finalized
from .engine import claim_handle, finish
from .writer import process, validate, verify_marker, writer_lock
from ..gaps import STREAMS
from ..storage.records import COLUMNS


def inspect_page(ctx, row):
    aid = row["aid"]
    task = j.task_for(row)
    receipt, path, data = finalized(ctx, aid)
    members, _ = validate(task, receipt, data)
    if (
        not receipt["complete"]
        or receipt["operation"] != row["op"]
        or row["digest"] != receipt["sha256"]
        or task.dataset == "metadata"
        or any(m[3] != "valid" for m in members)
        or {m[2] for m in members} != set(task.targets)
    ):
        raise ValueError("Original receipt or exact target membership is unconfirmed")
    with j.connection(ctx.db) as c:
        marker = c.execute("SELECT * FROM v2_capture_commits WHERE attempt=?", (aid,)).fetchone()
        if marker:
            verify_marker(c, marker, task, path.relative_to(ctx.root).as_posix(), receipt, members)
            state = "completed" if row["ack"] is not None else "readback_required"
        else:
            if row["ack"] is not None:
                raise ValueError("Acknowledgement without original commit marker")
            table = STREAMS[task.dataset]
            for _, _, end, _, values in members:
                stored = c.execute(
                    f"SELECT * FROM {table} WHERE symbol=? AND bucket_end_ms=?", (task.symbol, end)
                ).fetchone()
                if stored and any(stored[k] != values[k] for k in COLUMNS[table]):
                    raise ValueError("Existing canonical values differ")
            state = "safely_repairable"
    return dict(
        attempt=aid,
        original=row["op"],
        symbol=task.symbol,
        dataset=task.dataset,
        targets=list(task.targets),
        sha256=receipt["sha256"],
        state=state,
        marker=bool(marker),
        acknowledged=row["ack"] is not None,
    )


def review(ctx, operation, *, confirm=None):
    """A digest is required to settle the inspected scope. No request path is reachable."""
    if not isinstance(operation, str) or not 1 <= len(operation) <= 128:
        raise ValueError("Invalid operation")
    try:
        with ExitStack() as locks:
            locks.enter_context(claim_handle(ctx, "local-owner:" + operation))
            with j.connection(ctx.ops) as c:
                if not c.execute("SELECT 1 FROM active_local WHERE op=?", (operation,)).fetchone():
                    return dict(operation=operation, status="no_reservation", refetches=0)
                rows = c.execute(
                    """SELECT a.id aid,a.digest,a.ack,t.* FROM local_pages l
                    JOIN attempts a ON l.attempt=a.id JOIN tasks t ON t.id=a.task
                    WHERE l.op=? ORDER BY a.id LIMIT 129""",
                    (operation,),
                ).fetchall()
            if not 1 <= len(rows) <= 128:
                return dict(operation=operation, status="unknown_scope", refetches=0)
            for owner in sorted({r["op"] for r in rows}):
                locks.enter_context(claim_handle(ctx, owner))
            locks.enter_context(writer_lock(ctx))
            items = []
            for row in rows:
                try:
                    items.append(inspect_page(ctx, row))
                except (OSError, ValueError, KeyError, TypeError) as error:
                    items.append(dict(attempt=row["aid"], state="unknown", reason=str(error)))
            digest = sha256(json.dumps([operation, items], sort_keys=True).encode()).hexdigest()
            result = dict(
                operation=operation, status="reviewed", digest=digest, items=items, refetches=0
            )
            if confirm is None:
                return result
            if confirm != digest or any(i["state"] == "unknown" for i in items):
                raise ValueError("Disposition changed or evidence remains unknown")
            from .control import disk_ok

            if not disk_ok(ctx):
                raise ValueError("Storage reserve unavailable")
            for item in items:
                if item["state"] != "completed":
                    outcome = process(
                        ctx,
                        operation,
                        item["attempt"],
                        True,
                        readback_only=item["state"] == "readback_required",
                    )
                    if outcome != "stored":
                        raise ValueError("Disposition did not settle; reservation retained")
            finish(ctx, operation, "complete")
            with j.connection(ctx.ops, write=True) as c:
                j.event(
                    c, operation, None, "reviewed_local_disposition", digest=digest, items=items
                )
                if c.execute("SELECT 1 FROM sqlite_schema WHERE name='plan_claims'").fetchone():
                    # A finished wave keeps its original unknown outcome. Record later adjudication
                    # separately and release only the exact reviewed, now-proven members.
                    step = c.execute(
                        """SELECT s.plan FROM plan_steps s JOIN plans p ON p.id=s.plan
                                      WHERE s.op=? AND p.status='finished'""",
                        (operation,),
                    ).fetchone()
                    if step:
                        for item in items:
                            c.executemany(
                                "DELETE FROM plan_claims WHERE plan=? AND symbol=? AND ds=? AND end=?",
                                (
                                    (step[0], item["symbol"], item["dataset"], end)
                                    for end in item["targets"]
                                ),
                            )
                c.execute("DELETE FROM local_pages WHERE op=?", (operation,))
                c.execute("DELETE FROM active_local WHERE op=?", (operation,))
            result["status"] = "settled"
            return result
    except BlockingIOError:
        return dict(operation=operation, status="owner_busy", refetches=0)
