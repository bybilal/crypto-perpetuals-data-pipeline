"""Validate exact returned membership and commit one identified capture at a time."""

from collections import Counter
from contextlib import contextmanager
import fcntl
import hashlib
import json
import sqlite3
import time
from .capture import finalized
from .journal import connection, event, task_for
from .model import utc_ms, STEP
from ..normalization import normalize_oi, normalize_kline
from ..storage.records import COLUMNS, insert_observation
from ..storage.metadata import load_metadata
from ..gaps import STREAMS, reconcile_targets


def strict_json(data):
    def pairs(items):
        result = dict(items)
        if len(result) != len(items):
            raise ValueError("Duplicate JSON key")
        return result

    def invalid(_):
        raise ValueError("Nonfinite JSON number")

    return json.loads(data, parse_float=str, parse_constant=invalid, object_pairs_hook=pairs)


def validate(task, receipt, data):
    if not receipt["complete"]:
        raise ValueError("Oversized response retained as bounded prefix")
    if (receipt["symbol"], receipt["dataset"]) != (task.symbol, task.dataset):
        raise ValueError("Response identity differs from request")
    payload = strict_json(data)
    if task.dataset == "metadata":
        if not isinstance(payload, dict) or not isinstance(payload.get("symbols"), list):
            raise ValueError("Malformed metadata")
        return [], len(payload["symbols"])
    if not isinstance(payload, list) or len(payload) > 500:
        raise ValueError("Invalid page shape or row limit")
    expected = set(task.targets)
    members = []
    seen = {}
    conflicts = set()
    for num, raw in enumerate(payload):
        row = None
        market = None
        cover = None
        reason = "valid"
        try:
            row = (normalize_oi if task.dataset == "oi" else normalize_kline)(raw, task.symbol)
            market = row["source_timestamp_ms"] if task.dataset == "oi" else row["bucket_end_ms"]
            cover = row["bucket_end_ms"]
            if cover is None:
                if not task.targets[0] - STEP < market <= task.targets[-1]:
                    reason = "outside_range"
                else:
                    reason = "off_grid"
            elif cover not in expected:
                reason = "outside_target"
            elif task.dataset == "klines" and cover > receipt["market_as_of_ms"]:
                reason = "unfinished"
            if reason in ("valid", "off_grid"):
                if market in seen:
                    if row == seen[market]:
                        reason = "duplicate_in_capture"
                    else:
                        conflicts.add(market)
                else:
                    seen[market] = row
        except (KeyError, ValueError, TypeError, IndexError, ArithmeticError) as error:
            if (
                task.dataset == "oi"
                and isinstance(raw, dict)
                and raw.get("symbol") == task.symbol
                and type(raw.get("timestamp")) is int
            ):
                market = raw["timestamp"]
                cover = market if market in expected else None
            elif task.dataset == "klines" and isinstance(raw, list) and raw and type(raw[0]) is int:
                market = raw[0] + STEP
                cover = market if market in expected else None
            if market is not None and not -(2**63) <= market < 2**63:
                market = cover = None
            reason = type(error).__name__ + ": " + str(error)[:120]
        members.append([num, market, cover, reason, row])
    for member in members:
        if member[1] in conflicts:
            member[3] = "conflict_in_capture"
    return members, len(payload)


def core_run(c, op, started, mode):
    c.execute(
        "INSERT OR IGNORE INTO pipeline_runs VALUES(?,?,NULL,?,NULL,'running',NULL)",
        (op, started, mode),
    )


class CanonicalMismatch(ValueError):
    """A prior commit marker no longer agrees with canonical state or source ownership."""


def verify_marker(c, previous, task, relative, receipt, members):
    metadata = task.dataset == "metadata"
    source_table = "metadata_sources" if metadata else "raw_files"
    source_id = previous["metadata_id" if metadata else "source_id"]
    source = c.execute(
        f"SELECT file_path,sha256 FROM {source_table} WHERE id=?", (source_id,)
    ).fetchone()
    recorded_path = receipt.get("replay_source", {}).get("file_path", relative)
    if not source or tuple(source) != (recorded_path, receipt["sha256"]):
        raise CanonicalMismatch("Commit marker source path or digest differs")
    if metadata:
        return
    table = STREAMS[task.dataset]
    key = "source_timestamp_ms" if task.dataset == "oi" else "open_ms"
    outcomes = json.loads(previous["dispositions"])
    if len(outcomes) != len(members):
        raise CanonicalMismatch("Commit membership differs")
    for (ordinal, outcome, expected_owner), member in zip(outcomes, members):
        if ordinal != member[0]:
            raise CanonicalMismatch("Commit member identity differs")
        if outcome not in ("inserted", "matching", "noncovering"):
            continue
        expected = member[4]
        stored = c.execute(
            f"SELECT * FROM {table} WHERE symbol=? AND {key}=?", (task.symbol, expected[key])
        ).fetchone()
        if (
            not stored
            or stored["raw_file_id"] != expected_owner
            or any(stored[col] != expected[col] for col in COLUMNS[table])
        ):
            raise CanonicalMismatch(
                "Canonical row, values or original owner differ from commit marker"
            )


def core_write(
    ctx,
    op,
    aid,
    task,
    receipt,
    path,
    members,
    returned,
    original,
    started,
    original_kind,
    indexing_start,
    readback_only=False,
):
    relative = path.relative_to(ctx.root).as_posix()
    with connection(ctx.db, write=True, timeout=0.08) as c:
        prior = c.execute("SELECT * FROM v2_capture_commits WHERE attempt=?", (aid,)).fetchone()
        if prior:
            verify_marker(c, prior, task, relative, receipt, members)
            return dict(prior)
        if readback_only:
            raise CanonicalMismatch("Previously committed marker missing during readback")
        replay = receipt.get("replay_source")
        retrieved = replay["retrieved_at_ms"] if replay else receipt["received_ms"]
        mode = "offline" if replay or getattr(ctx, "offline_collection", False) else (
            "recovery" if original_kind == "recovery" else "online"
        )
        core_run(c, original, started, mode)
        if op != original:
            core_run(c, op, indexing_start, "offline")
        source = meta = None
        outcomes = []
        if replay:
            table = "metadata_sources" if task.dataset == "metadata" else "raw_files"
            indexed = c.execute(f"SELECT * FROM {table} WHERE id=?", (replay["id"],)).fetchone()
            if not indexed or (
                indexed["file_path"],
                indexed["sha256"],
                indexed["retrieved_at_ms"],
            ) != (replay["file_path"], receipt["sha256"], retrieved):
                raise CanonicalMismatch("Replay differs from the original indexed receipt")
            if task.dataset == "metadata":
                meta = indexed["id"]
            elif (indexed["symbol"], indexed["dataset"], indexed["interval"]) == (
                task.symbol,
                task.dataset,
                "5m",
            ):
                source = indexed["id"]
            else:
                raise CanonicalMismatch("Replay source stream differs")
        if getattr(ctx, "manifest_slot", None):
            ctx.require_registered(c, task)
        if task.dataset == "metadata" and not replay:
            load_metadata(
                c,
                ctx.raw,
                ctx.root,
                paths=[path],
                symbols=tuple(i.symbol for i in ctx.instruments),
                retrieved_ms=retrieved,
            )
            meta = c.execute(
                "SELECT id FROM metadata_sources WHERE file_path=?", (relative,)
            ).fetchone()[0]
        elif task.dataset != "metadata" and not replay:
            c.execute(
                "INSERT INTO raw_files(file_path,sha256,symbol,dataset,interval,retrieved_at_ms,record_count) VALUES(?,?,?,?,'5m',?,?)",
                (
                    relative,
                    receipt["sha256"],
                    task.symbol,
                    task.dataset,
                    retrieved,
                    returned,
                ),
            )
            source = c.execute(
                "SELECT id FROM raw_files WHERE file_path=?", (relative,)
            ).fetchone()[0]
        if task.dataset != "metadata":
            table = STREAMS[task.dataset]
            cols = COLUMNS[table]
            natural = "source_timestamp_ms" if task.dataset == "oi" else "open_ms"
            for index, market, cover, reason, row in members:
                if reason not in ("valid", "off_grid"):
                    outcomes.append([index, reason, None])
                    continue
                if insert_observation(c, table, row, source):
                    outcomes.append(
                        [index, "inserted" if cover is not None else "noncovering", source]
                    )
                else:
                    current = c.execute(
                        f"SELECT * FROM {table} WHERE symbol=? AND {natural}=?",
                        (task.symbol, row[natural]),
                    ).fetchone()
                    equal = all(current[col] == row[col] for col in cols)
                    outcomes.append(
                        [
                            index,
                            "matching" if equal else "canonical_conflict",
                            current["raw_file_id"],
                        ]
                    )
        column = "raw_file_id" if source else "metadata_source_id"
        c.execute(
            f"INSERT OR IGNORE INTO run_sources(run_id,{column}) VALUES(?,?)", (op, source or meta)
        )
        if not replay:
            # The sidecar claim is the original cycle identity, even when a different operation indexes bytes.
            cycle = hashlib.sha256(original.encode()).hexdigest()
            c.execute(
                "INSERT OR IGNORE INTO collection_cycles VALUES(?,NULL,?,'unknown',?,NULL,'allowed',NULL,NULL,'running')",
                (cycle, original, started),
            )
            c.execute("INSERT OR IGNORE INTO collection_run_links VALUES(?,?)", (cycle, original))
            c.execute(
                "INSERT OR IGNORE INTO collection_captures VALUES(?,?,?,?,?,?,?)",
                (
                    cycle,
                    task.symbol,
                    task.dataset,
                    str(path),
                    receipt["sha256"],
                    receipt["received_ms"],
                    source,
                ),
            )
            # This original successful HTTP response survives a later indexing repair.
            c.execute(
                "INSERT INTO collection_responses VALUES(?,?,?,?,?,?,?)",
                (
                    cycle,
                    task.symbol,
                    task.dataset,
                    receipt["received_ms"],
                    "response_saved",
                    receipt["status"],
                    str(path),
                ),
            )
            instrument = next((i for i in ctx.instruments if i.symbol == task.symbol), None)
            if instrument:
                c.execute(
                    "INSERT OR IGNORE INTO monitoring_windows VALUES('binance_usdm',?,?,'5m',?,NULL,NULL)",
                    (task.symbol, task.dataset, instrument.start),
                )
            reconcile_targets(c, task.symbol, task.dataset, task.targets, ctx.now(), op, utc_ms())
        c.execute(
            "INSERT INTO v2_capture_commits VALUES(?,?,?,?,?,NULL)",
            (aid, op, source, meta, json.dumps(outcomes, separators=(",", ":"))),
        )
        ctx.hook("before_commit", task, aid)
    ctx.hook("after_commit", task, aid)
    return dict(source_id=source, metadata_id=meta, dispositions=json.dumps(outcomes), operation=op)


def process(ctx, op, aid, repair=False, readback_only=False):
    picked_ms = utc_ms()
    with connection(ctx.ops) as c:
        a = c.execute(
            """SELECT a.*,t.symbol,t.ds,t.targets,t.kind,t.queued,t.op AS original,o.started,o.kind AS original_kind,(SELECT min(at) FROM events WHERE attempt=a.id AND kind='capture_ack') AS ready_at,(SELECT started FROM operations WHERE id=?) AS indexing_start FROM attempts a
                       JOIN tasks t ON t.id=a.task JOIN operations o ON o.id=t.op WHERE a.id=?""",
            (op, aid),
        ).fetchone()
    if a is None:
        raise ValueError("Unknown capture")
    task = task_for(a)
    phase = "integrity"
    try:
        receipt, path, data = finalized(ctx, aid)
        if receipt["operation"] != a["original"] or (
            a["digest"] is not None and a["digest"] != receipt["sha256"]
        ):
            raise ValueError("Receipt identity or digest mismatch")
        phase = "validation"
        validation_start = time.monotonic()
        members, returned = validate(task, receipt, data)
        validation_ms = round((time.monotonic() - validation_start) * 1000, 3)
        with connection(ctx.ops, write=True) as c:
            c.execute(
                "UPDATE attempts SET state='validated',path=?,digest=?,bytes=?,received=?,code=? WHERE id=?",
                (
                    path.relative_to(ctx.root).as_posix(),
                    receipt["sha256"],
                    len(data),
                    receipt["received_ms"],
                    receipt["status"],
                    aid,
                ),
            )
            c.executemany(
                "INSERT OR IGNORE INTO members VALUES(?,?,?,?,?,?)",
                (
                    (aid, i, m, b, int(reason in ("valid", "off_grid")), reason)
                    for i, m, b, reason, row in members
                ),
            )
            event(
                c,
                op,
                aid,
                "validated",
                validation_ms=validation_ms,
                writer_queue_ms=max(0, picked_ms - a["ready_at"])
                if a["ready_at"] is not None
                else None,
                returned=returned,
                dispositions=dict(Counter(m[3] for m in members)),
                original=a["original"],
            )
        phase = "write"
        ctx.hook("before_write", task, aid)
        start = time.monotonic()
        commit = core_write(
            ctx,
            op,
            aid,
            task,
            receipt,
            path,
            members,
            returned,
            a["original"],
            a["started"],
            a["original_kind"],
            a["indexing_start"],
            readback_only,
        )
        durable_return_ms = utc_ms()
        returned_at = time.monotonic()
        phase = "ack"
        ctx.hook("before_ack", task, aid)
        if receipt.get("transport"):
            with connection(ctx.db) as readback:
                previous = readback.execute(
                    "SELECT * FROM v2_capture_commits WHERE attempt=?", (aid,)
                ).fetchone()
                if not previous:
                    raise CanonicalMismatch("Missing canonical commit marker on readback")
                verify_marker(readback, previous, task, path.relative_to(ctx.root).as_posix(), receipt, members)
        with connection(ctx.ops, write=True) as c:
            outcomes = [x[1] for x in json.loads(commit["dispositions"])]
            allowed = {"inserted", "noncovering", "matching", "duplicate_in_capture"}
            if any(v in ("inserted", "matching") for v in outcomes):
                # A current open candle commonly accompanies a verified closed prefix.
                allowed.add("unfinished")
            state = "quarantined" if any(v not in allowed for v in outcomes) else "stored"
            ack = utc_ms()
            c.execute(
                "UPDATE attempts SET state=?,ack=?,reserved=0,repair=?,reason=NULL WHERE id=?",
                (state, ack, op if repair else a["repair"], aid),
            )
            c.execute("UPDATE tasks SET state=? WHERE id=?", (state, a["task"]))
            event(
                c,
                op,
                aid,
                "readback_ack" if repair else "write_ack",
                source=commit["source_id"],
                original=a["original"],
                counts=dict(Counter(outcomes)),
                writer_ms=round((time.monotonic() - start) * 1000, 3),
                canonical_transaction_ms=round((returned_at - start) * 1000, 3),
                commit_return_to_ack_record_ms=round((time.monotonic() - returned_at) * 1000, 3),
                fresh_to_durable_return_ms=durable_return_ms - a["queued"]
                if task.kind == "fresh" and not repair
                else None,
                age_ms=ack - a["admitted"],
            )
        return state
    except Exception as error:
        if isinstance(error, CanonicalMismatch):
            state = "integrity_failed"
        elif phase == "write":
            try:
                with connection(ctx.db, timeout=0.05) as c:
                    landed = c.execute(
                        "SELECT 1 FROM v2_capture_commits WHERE attempt=?", (aid,)
                    ).fetchone()
                state = "commit_unconfirmed" if landed else "write_failed"
            except sqlite3.Error:
                state = "commit_unconfirmed"
        else:
            state = {
                "integrity": "integrity_failed",
                "validation": "rejected",
                "ack": "commit_unconfirmed",
            }[phase]
        with connection(ctx.ops, write=True) as c:
            c.execute(
                "UPDATE attempts SET state=?,reason=?,reserved=0 WHERE id=?",
                (state, str(error)[:180], aid),
            )
            c.execute("UPDATE tasks SET state=? WHERE id=?", (state, a["task"]))
            event(c, op, aid, state, error=type(error).__name__, detail=str(error)[:180])
        return state


@contextmanager
def writer_lock(ctx):
    with (ctx.ops.parent / "writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)
