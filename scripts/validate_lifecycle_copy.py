"""Verify core-v4 preservation and lifecycle compatibility on a new offline copy."""
import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import time

from crypto_pipeline.cycle_migration import migrate
from crypto_pipeline.storage.migrations import apply_migrations


def fingerprint(db):
    result = {}
    for name, sql in db.execute("SELECT name,sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"):
        quoted = '"' + name.replace('"', '""') + '"'
        # Every engine table is a rowid table. Order it explicitly and stream even large metadata rows.
        digest = hashlib.sha256()
        count = 0
        for row in db.execute(f"SELECT * FROM {quoted} ORDER BY rowid"):
            encoded = repr(tuple(row)).encode()
            digest.update(len(encoded).to_bytes(8, "big"))
            digest.update(encoded)
            count += 1
        result[name] = dict(schema=sql, rows=count, sha256=digest.hexdigest())
    return result


def duplicate(source, target):
    with closing(sqlite3.connect(source.resolve(strict=True).as_uri() + "?mode=ro", uri=True)) as src:
        src.execute("PRAGMA query_only=ON")
        with closing(sqlite3.connect(target)) as dst:
            src.backup(dst)


def validate(source, out):
    source = source.resolve(strict=True)
    out.mkdir(parents=True, exist_ok=False)
    baseline, target = out / "baseline.sqlite3", out / "snapshot.sqlite3"
    duplicate(source, baseline)
    duplicate(baseline, target)
    with closing(sqlite3.connect(baseline.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        before = fingerprint(db)
        initial_extension = (db.execute("SELECT version FROM collection_schema_version").fetchone()[0]
                             if "collection_schema_version" in before else None)
    with closing(sqlite3.connect(target)) as db:
        started = time.perf_counter()
        migrate(db, target)
        duration = time.perf_counter() - started
        after = fingerprint(db)
        for table, previous in before.items():
            if table == "collection_schema_version" and initial_extension == 1:
                continue
            if after.get(table) != previous:
                raise ValueError(f"Existing table changed: {table}")
        migrate(db, target)
        apply_migrations(db)
        if fingerprint(db) != after:
            raise ValueError("Repeated migrations changed stored evidence")
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
        violations = db.execute("PRAGMA foreign_key_check").fetchall()
        versions = (db.execute("PRAGMA user_version").fetchone()[0], db.execute("SELECT version FROM collection_schema_version").fetchone()[0])
        if (integrity, violations, versions) != ("ok", [], (4, 2)):
            raise ValueError("Copy failed validation")
    from crypto_pipeline.parallel.manifest_readback import readonly
    with closing(readonly(target)) as reader:
        if reader.execute("PRAGMA query_only").fetchone()[0] != 1:
            raise ValueError("Expected a read-only validation connection")
        readback = {name: reader.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
                    for name in ("raw_files", "oi_observations", "price_candles",
                                 "monitoring_windows", "collection_run_links")}
    result = dict(baseline=str(baseline), snapshot=str(target), before_bytes=baseline.stat().st_size,
                  after_bytes=target.stat().st_size, initial_extension=initial_extension, versions=versions,
                  migration_seconds=duration, original_tables=len(before), preserved_rows=sum(v["rows"] for k,v in before.items() if k != "collection_schema_version" or initial_extension != 1),
                  added_tables=sorted(after.keys()-before.keys()), original_table_hashes=before,
                  integrity=integrity, foreign_key_violations=len(violations), read_only_row_counts=readback, repeatable=True)
    (out / "report.json").write_text(json.dumps(result, indent=2))
    print(json.dumps({k:v for k,v in result.items() if k != "original_table_hashes"}, indent=2))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    validate(args.source, args.output.resolve())
