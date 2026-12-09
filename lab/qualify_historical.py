"""Qualify the preserved 20-contract planning range on a restored private copy and synthetic peer."""
import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import statistics
import sys
import time

from crypto_pipeline import access_breaker
from crypto_pipeline.gaps import STREAMS
from crypto_pipeline.normalization import normalize_oi, normalize_kline
from crypto_pipeline.parallel.historical import Batch
from crypto_pipeline.parallel.historical_plan import STEP, plan
from crypto_pipeline.parallel.historical_report import report
from crypto_pipeline.parallel.manifest import Roster, packed
from historical_rehearsal import peer
from phase2_fixture import values


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def ro(path):
    db = sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)
    db.row_factory = sqlite3.Row
    return db


def write(path, doc):
    path.write_text(json.dumps(doc, indent=2) + "\n")


def verify_restore(root, reference):
    point = json.loads((reference / "CHECKPOINT.json").read_bytes())
    assert sha(reference / "SOURCE_INVENTORY.json") == point["source_inventory_sha256"]
    rows = json.loads((reference / "SOURCE_INVENTORY.json").read_bytes())
    for rec in rows:
        if not rec["input_family"]:
            assert sha(root / rec["path"]) == rec["sha256"], rec["path"]
    for rec in point["sqlite"].values():
        a, b = (base / rec["relative_path"] for base in (root, reference))
        assert a.stat().st_ino != b.stat().st_ino and sha(a) == sha(b) == rec["sha256"]
        with closing(ro(a)) as d:
            assert d.execute("PRAGMA integrity_check").fetchone()[0] == "ok" and not d.execute("PRAGMA foreign_key_check").fetchall()
    return point


def preserve_original(root, reference, grant):
    """Read every pre-existing application row and verify allowed state transitions by field."""
    checked = {}
    for label, rel in (("canonical", "data/db/market_data.sqlite3"), ("dispatch", "data/state/dispatch.sqlite3"),
                      ("canary", "data/state/one-slot.sqlite3")):
        counts = {}
        with closing(ro(reference / rel)) as src, closing(ro(root / rel)) as dst:
            for table, ddl in src.execute("SELECT name,sql FROM sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*'"):
                # SQLite rowids are preserved by these append-only operations. Explicit primary
                # keys cover tables defined WITHOUT ROWID.
                cols = list(src.execute(f"PRAGMA table_info({table})"))
                keys = [x[1] for x in sorted(cols, key=lambda x:x[5]) if x[5]] if "WITHOUT ROWID" in ddl.upper() else []
                fields = ", ".join(keys) if keys else "rowid"
                predicate = " AND ".join(k + "=?" for k in keys) if keys else "rowid=?"
                old_rows = changed = 0
                for row in src.execute(f"SELECT {fields},* FROM {table}"):
                    width = len(keys) if keys else 1
                    old = dict(zip([x[1] for x in cols], tuple(row)[width:]))
                    result = dst.execute(f"SELECT * FROM {table} WHERE {predicate}", tuple(row)[:width]).fetchone()
                    assert result is not None, (label, table, "original missing")
                    diffs = {k for k in old if old[k] != result[k]}
                    if diffs:
                        if label == "canonical" and table == "observation_gaps":
                            assert diffs <= {"status", "reconciled_ms", "recovered_ms", "recovered_run_id", "raw_file_id"}
                            assert old["status"] == "missing" and result["status"] == "recovered"
                            assert result["recovered_run_id"].startswith(grant.token + "-p")
                            owner = dst.execute("SELECT raw_file_id FROM " + STREAMS[result["dataset"]] + " WHERE symbol=? AND bucket_end_ms=?",
                                              (result["symbol"], result["bucket_end_ms"])).fetchone()
                            assert owner and owner[0] == result["raw_file_id"]
                        elif label == "dispatch" and table == "config":
                            assert diffs <= {"last_quota", "floor_weight", "floor_at"}
                        else:
                            raise ValueError((label, table, "unexpected change", sorted(diffs)))
                        changed += 1
                    old_rows += 1
                counts[table] = {"original": old_rows, "allowed_updates": changed}
            if label == "canonical":
                row = dst.execute("SELECT close_price,raw_file_id FROM price_candles WHERE symbol='BTCUSDT' AND open_ms=1795685400000").fetchone()
                assert tuple(row) == ("60780.20", 4535)
        checked[label] = counts
    return checked


def stats(data):
    if not data:
        return {}
    ordered = sorted(data)
    return dict(min=min(data), median=statistics.median(data), p95=ordered[min(len(ordered) - 1, int(.95 * len(ordered)))], max=max(data))


def verify_pages(root, grant, summary, seen):
    by_path = {r["path"]:r for r in seen}
    assert len(seen) == len(by_path) == len(grant.pages)
    verified = 0
    with closing(ro(root / "data/db/market_data.sqlite3")) as d:
        for p, m in zip(grant.pages, summary["pages"], strict=True):
            receipt = d.execute("SELECT * FROM raw_files WHERE id=?", (m["source"],)).fetchone()
            path = root / receipt["file_path"]
            wire = by_path[p.path]
            assert sha(path) == wire["sha256"] == receipt["sha256"]
            raw = json.loads(path.read_bytes())
            assert len(raw) == p.count == wire["count"] and m["entity_bytes"] == path.stat().st_size
            for i, end in enumerate(p.task.targets):
                expected = values(p.symbol, p.dataset, end)
                assert raw[i] == expected
                native = (normalize_oi if p.dataset == "oi" else normalize_kline)(expected, p.symbol)
                row = d.execute("SELECT * FROM " + STREAMS[p.dataset] + " WHERE symbol=? AND bucket_end_ms=?", (p.symbol, end)).fetchone()
                assert row["raw_file_id"] == m["source"] and all(row[k] == v for k, v in native.items())
                verified += 1
    return verified


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "reference", "out"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--scope", choices=("post", "earlier"), required=True)
    args = parser.parse_args()
    root, reference, out = args.root.resolve(), args.reference.resolve(), args.out.resolve()
    outer = Path(os.environ["ENGINE_LAB_ROOT"]).resolve()
    assert os.environ["ENGINE_LAB_GUARDED"] == "1" and root != reference and all(p.is_relative_to(outer) for p in (root, reference, out))
    assert not out.exists()
    out.mkdir()
    point = verify_restore(root, reference)
    asof = int(datetime.fromisoformat(point["captured_utc"]).timestamp() * 1000)
    stop = ((asof - 600000) // 3600000) * 3600000
    roster = Roster.reviewed(20)
    db = root / "data/db/market_data.sqlite3"
    with closing(ro(db)) as d:
        bounds = {ds: d.execute("SELECT max(bucket_end_ms) FROM " + table).fetchone()[0] for ds, table in STREAMS.items()}
        if args.scope == "post":
            ranges = [(m.symbol, ds, bounds[ds] + STEP, stop + STEP) for m in roster.entries for ds in STREAMS]
        else:
            earliest = d.execute("""SELECT symbol,bucket_end_ms FROM observation_gaps g
                WHERE dataset='oi' AND status='missing' AND NOT EXISTS(SELECT 1 FROM oi_observations o
                WHERE o.symbol=g.symbol AND o.bucket_end_ms=g.bucket_end_ms) ORDER BY bucket_end_ms,symbol LIMIT 1""").fetchone()
            ranges = [(earliest[0], "oi", earliest[1], earliest[1] + 25 * STEP)]
    args_plan = dict(token="range-" + args.scope + "-qualification", as_of=asof, opens=asof,
                   expires=asof + 12 * 3600000, source=sha(reference / "CHECKPOINT.json"))
    g = plan(db, ranges, **args_plan)
    write(out / "sealed-plan.json", {"seal": g.seal, "grant": g.document})
    write(out / "spec.json", dict(ranges=ranges, **args_plan))
    # Preserve the restored control bytes; exercise the passed branch on this disposable clone only.
    old = (root / "data/state/binance-access.json").read_bytes()
    assert old == (reference / "data/state/binance-access.json").read_bytes()
    (out / "restored-incident.json").write_bytes(old)
    access_breaker.save({"version": 1, "suspended": False, "fixture": "isolated synthetic HTTP only"}, root / "data/state/binance-access.json")
    measurements = []
    total_time = time.monotonic()
    with peer(g) as (port, seen):
        for batch in range((len(g.pages) + 7) // 8):
            started = time.monotonic()
            done = Batch(root, g, port=port, clock=lambda:asof).run()
            measurements.append(dict(batch=batch + 1, seconds=time.monotonic() - started,
                        pages=len(done["processed"]), next_page=done["next_page"], state=done["state"],
                        batch_high_water=done["batch_high_water"], aggregate_high_water=done["aggregate_high_water"]))
            write(out / "batches.json", measurements)
        repeated = Batch(root, g, port=port, clock=lambda:asof).run()
        assert repeated == dict(state="complete", next_page=len(g.pages), processed=[])
    elapsed = time.monotonic() - total_time
    summary = report(root, g)
    write(out / "ledger.json", summary)
    write(out / "peer-receipts.json", seen)
    totals = summary["totals"]
    assert totals["physical_gets"] == len(seen) == len(g.pages) and totals["unbalanced_starts"] == totals["unresolved"] == 0
    assert sum(r["entity_bytes"] for r in seen) == totals["entity_bytes"]
    verified = verify_pages(root, g, summary, seen)
    assert verified == totals["inserted"] == totals["expected"] == totals["unique_returned_keys"]
    old_counts = preserve_original(root, reference, g)
    assert old_counts["canonical"]["observation_gaps"]["allowed_updates"] == totals["recovered_registry"]
    with closing(ro(root / "data/state/dispatch.sqlite3")) as d:
        timing = {}
        for kind, key in (("validated", "writer_queue_ms"), ("write_ack", "writer_ms"), ("transport_timing", "provider_ms"),
                         ("transport_timing", "capture_fsync_ms"), ("admitted", "queue_ms")):
            times = [json.loads(row[0])[key] for row in d.execute("SELECT detail FROM events WHERE op GLOB ? AND kind=?", (g.token + "-p*", kind))]
            timing[key] = stats([i for i in times if i is not None])
        lat = [r[0] for r in d.execute("""SELECT a.ack-a.admitted FROM attempts a JOIN tasks t ON a.task=t.id
                                     WHERE t.op GLOB ?""", (g.token + "-p*",))]
        timing["admission_to_write_ack_ms"] = stats(lat)
        assert not d.execute("SELECT 1 FROM attempts WHERE reserved>0").fetchone()
        assert not d.execute("SELECT 1 FROM dispatch_leases").fetchone()
    unchanged_raw = 0
    for item in json.loads((reference / "SOURCE_INVENTORY.json").read_bytes()):
        if item["path"].startswith("data/raw/"):
            assert sha(root / item["path"]) == item["sha256"], item["path"]
            unchanged_raw += 1
    with closing(ro(root / "data/state/dispatch.sqlite3")) as ledger, closing(ro(db)) as canonical:
        rev, document = ledger.execute("SELECT revision,document FROM manifest_publications").fetchone()
        assert hashlib.sha256(document.encode()).hexdigest() == rev
        fleet = json.loads(document)
        for cell in fleet["periods"]:
            stored = canonical.execute("SELECT * FROM " + STREAMS[cell["dataset"]] +
                       " WHERE symbol=? AND bucket_end_ms=?", (cell["symbol"],cell["end_ms"])).fetchone()
            assert stored["raw_file_id"] == cell["owner_id"]
            assert all(stored[k] == v for k, v in cell["native_values"].items())
        assert fleet["environment"] == "production" and len(fleet["periods"]) == 1000
    sizes = {}
    for name, database in point["sqlite"].items():
        path = root / database["relative_path"]
        with closing(ro(path)) as d:
            assert d.execute("PRAGMA integrity_check").fetchone()[0] == "ok" and not d.execute("PRAGMA foreign_key_check").fetchall()
        sizes[name] = dict(before=database["sizes_bytes"], after=path.stat().st_size, integrity="ok", fk_violations=0)
    raw_bytes = sum(f.stat().st_size for m in summary["pages"] for f in (root / "data/raw/v2" / m["attempt"]).iterdir())
    outstats = dict(scope=args.scope, source_environment="isolated-loopback / synthetic",
                  seal=g.seal, cutoff_inclusive=stop, source_snapshot=point["captured_utc"], verified=verified,
                  production_or_public_provider_requests=0, totals=totals, protected_rows=old_counts,
                  protected_one_slot_sha256=sha(root / "data/state/one-slot.sqlite3"), db_sizes=sizes,
                  actual_new_capture_and_receipt_bytes=raw_bytes, elapsed_seconds=elapsed, batch_seconds=stats([m["seconds"] for m in measurements]),
                  batch_high_water=max(m["batch_high_water"] for m in measurements), aggregate_high_water=measurements[-1]["aggregate_high_water"],
                  process_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024),
                  timing_ms=timing, writer_drained=True, repeat_physical_gets=0)
    outstats.update(unchanged_original_raw_files=unchanged_raw, original_fleet_verified=1000,
                    original_fleet_source=fleet["commit"], original_publication=rev)
    write(out / "summary.json", outstats)
    print(json.dumps(outstats))

if __name__ == "__main__":
    main()
