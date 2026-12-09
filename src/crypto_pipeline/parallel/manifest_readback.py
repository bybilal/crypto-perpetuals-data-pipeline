"""Publish bounded, immutable evidence for one manifest slot from its two local databases."""

from collections import Counter
from contextlib import closing
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from types import SimpleNamespace

from ..gaps import STREAMS
from ..normalization import normalize_kline, normalize_oi
from ..storage.records import COLUMNS
from . import journal as j
from .capture import finalized
from .model import Limits
from .manifest import digest, packed
from .writer import strict_json


def readonly(path):
    c = sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro", uri=True, timeout=1)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA query_only=ON")
    return c


def project(root, slot, origins=None):
    """Compare actual saved rows and source bytes. Source IDs are database-local."""
    root = Path(root).resolve()
    core = root/"data/db/market_data.sqlite3"
    ops = root/"data/state/dispatch.sqlite3"
    origins = origins or {}
    environment = getattr(slot, "environment", "isolated-loopback")

    @lru_cache(maxsize=1024)
    def body(relative, expected, ds, symbol):
        if not relative or not expected:
            return None
        path = (root/relative).resolve()
        if not path.is_relative_to((root/"data/raw").resolve()) or not path.is_file():
            return None
        if path.stat().st_size > slot.budgets["market_bytes"]:
            return None
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != expected:
            return None
        members = {}
        for raw in strict_json(data):
            row = (normalize_oi if ds == "oi" else normalize_kline)(raw, symbol)
            members[row["bucket_end_ms"]] = row
        return members

    capture_context = SimpleNamespace(
        raw=root / "data/raw",
        limits=Limits(body_bytes=slot.budgets["market_bytes"]),  # Only OI and candle receipts enter this view.
    )

    def receipt_matches(attempt, task):
        if not attempt or not attempt["path"] or not attempt["wire_path"]:
            return None
        try:
            receipt, path, _ = finalized(capture_context, attempt["aid"])
            return (
                path.relative_to(root).as_posix() == attempt["path"]
                and receipt.get("operation") == slot.token
                and receipt.get("symbol") == task.symbol
                and receipt.get("dataset") == task.dataset
                and receipt.get("sha256") == attempt["digest"]
                and receipt.get("received_ms") == attempt["received"]
                and receipt.get("status") == 200
                and receipt.get("complete") is True
                and receipt.get("transport", {}).get("request_path") == slot.route(task) == attempt["wire_path"]
                and receipt.get("manifest", {}).get("environment") == environment
                and receipt.get("manifest", {}).get("seal") == slot.seal
                and receipt.get("manifest", {}).get("sha256") == slot.roster.file_hash
            )
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return False

    periods = []
    with closing(readonly(ops)) as c:
        c.execute("ATTACH DATABASE ? AS core", (core.as_uri()+"?mode=ro",))
        c.execute("BEGIN")
        grant = c.execute("SELECT g.*, (SELECT count(*) FROM core.v2_capture_commits "
                          "WHERE operation=g.token) AS commits FROM manifest_slots g WHERE token=?",
                          (slot.token,)).fetchone()
        if not grant or grant["seal"] != slot.seal:
            raise ValueError("Unknown manifest grant")
        tasks = c.execute("""SELECT t.*,a.id aid,a.state attempt_state,a.ack,a.digest,a.path,
                         a.code,a.received,a.repair,w.path wire_path,co.source_id,co.dispositions,co.operation indexed_by
                         FROM tasks t LEFT JOIN attempts a ON a.task=t.id
                         LEFT JOIN manifest_wires w ON w.attempt=a.id
                         LEFT JOIN core.v2_capture_commits co ON co.attempt=a.id
                         WHERE t.op=? AND t.ds!='metadata'""", (slot.token,)).fetchall()
        taskmap = {(t["symbol"], t["ds"]):t for t in tasks}
        phases = {}
        for aid, kind, detail in c.execute(
                "SELECT attempt,kind,detail FROM events WHERE op=? AND kind IN "
                "('http_account','capture_ack','body_validated') ORDER BY seq", (slot.token,)):
            phases.setdefault(aid, {})[kind] = json.loads(detail)
        metadata = c.execute("SELECT detail FROM events WHERE op=? AND kind='metadata_cache_hit'",
                             (slot.token,)).fetchone()
        if metadata:
            metadata_id = json.loads(metadata[0])["metadata_source_id"]
        else:
            rec = c.execute("SELECT metadata_id FROM core.v2_capture_commits WHERE operation=? "
                            "AND metadata_id IS NOT NULL", (slot.token,)).fetchone()
            metadata_id = rec[0] if rec else None
        for task in slot.tasks[1:]:
            t = taskmap.get((task.symbol, task.dataset))
            table = STREAMS[task.dataset]
            stored = {r["bucket_end_ms"]:dict(r) for r in c.execute(
                f"SELECT o.*,f.file_path owner_path,f.sha256 owner_hash FROM core.{table} o "
                "LEFT JOIN core.raw_files f ON f.id=o.raw_file_id WHERE o.symbol=? "
                "AND o.bucket_end_ms BETWEEN ? AND ?",
                (task.symbol, task.targets[0], task.targets[-1]))}
            returned = {}
            member_counts = Counter()
            co = {}
            proof = phases.get(t["aid"], {}) if t else {}
            if t:
                for item in c.execute("SELECT * FROM members WHERE attempt=? ORDER BY ordinal", (t["aid"],)):
                    end = item["cover_ms"]
                    member_counts[end] += 1
                    # The first valid ordinal owns the target. A repeated identical member remains evidence.
                    returned.setdefault(end, item)
                co = {m[0]:m[1] for m in json.loads(t["dispositions"] or "[]")}
            incoming = body(t["path"], t["digest"], task.dataset, task.symbol) if t else None
            receipt_verified = receipt_matches(t, task)
            indexed_member_counts = incoming is not None and (bool(returned) or not incoming)
            for end in task.targets:
                row = stored.get(end)
                member = returned.get(end)
                result = co.get(member["ordinal"]) if member else None
                state = t["attempt_state"] if t else None
                peer = incoming.get(end) if incoming is not None else None
                committed = result in ("inserted", "matching", "canonical_conflict")
                owner_match = None
                if row:
                    original = body(row["owner_path"], row["owner_hash"], task.dataset, task.symbol)
                    if original is not None:
                        original_row = original.get(end)
                        owner_match = bool(original_row and all(row[k] == original_row[k] for k in COLUMNS[table]))
                compare = (all(row[k] == peer[k] for k in COLUMNS[table]) if row and peer else None)
                if result == "canonical_conflict":
                    status = "conflict"
                elif state == "commit_unconfirmed" or (committed and not t["ack"]):
                    status = "commit_unconfirmed"
                elif state == "write_failed" and peer and receipt_verified:
                    status = "write_failed_preserved"
                elif committed and compare and owner_match and t["ack"] and receipt_verified:
                    status = "stored_repaired" if t["repair"] or t["indexed_by"] != slot.token else result
                elif incoming is not None and not peer:
                    status = "omitted"
                elif state == "request_failed":
                    status = "request_failed"
                else:
                    status = "unconfirmed"
                src_hash = t["digest"] if t else None
                origin = origins.get((task.symbol, task.dataset, src_hash))
                periods.append(dict(symbol=task.symbol, dataset=task.dataset, end_ms=end,
                    status=status, requested=True, wire_reserved=bool(t and t["wire_path"]),
                    has_validated_member=bool(member and member["valid"]),
                    transport_complete=proof.get("http_account", {}).get("complete"),
                    durable_capture_ack="capture_ack" in proof, receipt_verified=receipt_verified,
                    validated_body="body_validated" in proof,
                    metadata_source_id=metadata_id,
                    returned=(peer is not None) if incoming is not None else None,
                    returned_member_count=member_counts[end] if indexed_member_counts else None,
                    saved_bytes_verified=incoming is not None, canonical_present=row is not None,
                    canonical_committed=committed, acknowledged=bool(t and t["ack"]),
                    owner_bytes_and_values_match=owner_match, incoming_matches_owner=compare,
                    consumer_ready=status in ("matching", "inserted", "stored_repaired"),
                    attempt=t["aid"] if t else None, raw_id=t["source_id"] if t else None,
                    incoming_sha256=src_hash, incoming_path=t["path"] if t else None,
                    received_ms=t["received"] if t else None, owner_id=row["raw_file_id"] if row else None,
                    owner_sha256=row["owner_hash"] if row else None,
                    native_values={k:row[k] for k in COLUMNS[table]} if row else None,
                    input_origin=origin, environment=environment, venue=slot.roster.venue,
                    interval="5m"))
        wire = [dict(r) for r in c.execute("SELECT * FROM manifest_wires WHERE token=? ORDER BY rowid",
                                         (slot.token,))]
    return dict(version="manifest-evidence/1", seal=slot.seal, operation=slot.token,
                manifest_sha256=slot.roster.file_hash, slot_ms=slot.utc_ms, commit=slot.commit,
                tree=slot.tree, environment=environment, venue=slot.roster.venue,
                counts=dict(Counter(p["status"] for p in periods)), wire=wire, periods=periods,
                target_count=len(periods), consumer_ready_count=sum(p["consumer_ready"] for p in periods),
                full_coverage=all(p["consumer_ready"] for p in periods),
                metadata_source_id=metadata_id, dispatch_state=grant["state"])


def publish(root, slot, origins=None):
    doc = project(root, slot, origins)
    revision = digest(doc)
    with j.connection(Path(root)/"data/state/dispatch.sqlite3", write=True) as c:
        c.execute("CREATE TABLE IF NOT EXISTS manifest_publications("
                  "revision TEXT PRIMARY KEY, token TEXT NOT NULL, document TEXT NOT NULL)")
        c.execute("INSERT OR IGNORE INTO manifest_publications VALUES(?,?,?)",
                  (revision, slot.token, packed(doc)))
    return revision


def publication(root, revision):
    if not isinstance(revision, str) or not re.fullmatch("[0-9a-f]{64}", revision):
        raise ValueError("Invalid publication revision")
    with closing(readonly(Path(root)/"data/state/dispatch.sqlite3")) as c:
        item = c.execute("SELECT document FROM manifest_publications WHERE revision=?", (revision,)).fetchone()
    if not item:
        raise KeyError(revision)
    doc = json.loads(item[0])
    if digest(doc) != revision:
        raise ValueError("Publication digest differs")
    return doc


def read_api(root):
    """Read-only ASGI interface for an immutable collection publication. It has no control routes."""
    from fastapi import FastAPI, HTTPException
    app = FastAPI(title="Engine V2 collection publications", docs_url=None, redoc_url=None)
    def view(revision):
        try:
            return publication(root, revision)
        except KeyError:
            raise HTTPException(404, "Unknown publication") from None
        except (ValueError, sqlite3.Error) as exc:
            raise HTTPException(409, "Publication unavailable or invalid") from exc

    @app.get("/v1/publications/{revision}/fleet")
    def fleet(revision:str):
        doc = view(revision)
        groups = {}
        for p in doc["periods"]:
            groups.setdefault(p["symbol"], Counter())[p["status"]] += 1
        return dict(revision=revision, environment=doc["environment"], contracts=groups)

    @app.get("/v1/publications/{revision}/contracts/{symbol}")
    def matrix(revision:str, symbol:str):
        rows = [{k:p[k] for k in ("dataset", "end_ms", "status", "owner_id", "consumer_ready")}
              for p in view(revision)["periods"] if p["symbol"] == symbol]
        if not rows:
            raise HTTPException(404, "Unknown contract")
        return dict(revision=revision, cells=rows)

    @app.get("/v1/publications/{revision}/contracts/{symbol}/{dataset}/{end_ms}")
    def period(revision:str, symbol:str, dataset:str, end_ms:int):
        for p in view(revision)["periods"]:
            if (p["symbol"], p["dataset"], p["end_ms"]) == (symbol, dataset, end_ms):
                return dict(revision=revision, period=p)
        raise HTTPException(404, "Unknown target")
    return app
