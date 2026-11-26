from contextlib import closing
import hashlib
import json
import sqlite3

import pytest
from historical_integrity import audit, oracle, read_fixed, fingerprint
from phase2_fixture import setup, values, FOCUS


@pytest.mark.parametrize(
    "case",
    ["good", "swap", "changed_value", "corrupt", "missing", "lexical", "unfinished"],
)
def test_independent_archive_oracle_and_resume(tmp_path, case):
    root = tmp_path / "archive"
    ctx = setup(root)
    symbol = "BTCUSDT"
    ds = "klines" if case == "unfinished" else "oi"
    a = values(symbol, ds, FOCUS)
    path = ctx.raw / (symbol + "_" + ds + "_capture.json")
    raw = json.dumps([a]).encode()
    path.write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    _, fields = oracle(ds, symbol, a)
    with sqlite3.connect(ctx.db) as c:
        c.execute(
            "INSERT INTO raw_files VALUES(1,?,?,?,?,'5m',?,1)",
            (
                str(path),
                digest,
                "1000PEPEUSDT" if case == "swap" else symbol,
                ds,
                FOCUS - 1 if case == "unfinished" else FOCUS,
            ),
        )
        if ds == "oi":
            if case == "changed_value":
                fields[2] = "1.234"
            if case == "lexical":
                fields[2] += "0"
            c.execute(
                "INSERT INTO oi_observations VALUES(?,?,?,?,?,?,1)", (symbol, *fields)
            )
    if case == "corrupt":
        path.write_bytes(b"[")
    if case == "missing":
        path.unlink()
    (ctx.raw / "stray.json").write_text("[]")
    out = tmp_path / "audit.sqlite3"
    snapshot = tmp_path / "snapshot.sqlite3"
    with (
        closing(sqlite3.connect(ctx.db)) as source,
        closing(sqlite3.connect(snapshot)) as dest,
    ):
        source.backup(dest)
    first = audit(snapshot, root, out, batch=1, max_batches=1)
    assert first["publication"]["published_ms"] is None
    final = audit(snapshot, root, out, batch=1)
    assert final["publication"]["published_ms"]
    assert audit(snapshot, root, out) == final
    with closing(sqlite3.connect(out)) as c:
        assert (
            c.execute(
                "SELECT count(*) FROM files WHERE kind='unreferenced'"
            ).fetchone()[0]
            == 1
        )
        result = c.execute(
            "SELECT physical,hash_state,meaning FROM files WHERE kind='market'"
        ).fetchone()
        if case in ("swap", "changed_value", "corrupt"):
            assert result[2] == "fail"
        if case == "corrupt":
            assert result[1] == "fail"
        if case == "missing":
            assert result[0] == "missing"
        if case == "changed_value":
            assert (
                c.execute("SELECT result,detail FROM members").fetchone()[0]
                == "owner_conflict"
            )
        if case == "lexical":
            assert c.execute("SELECT result,lexical FROM members").fetchone() == (
                "owner_match",
                0,
            )
        if case == "unfinished":
            assert (
                c.execute("SELECT result FROM members").fetchone()[0]
                == "unfinished_at_capture"
            )
        if case == "good":
            assert final["canonical"][0]["verified"] == 1


def test_changed_inventory_file_is_not_certified(tmp_path):
    p = tmp_path / "file"
    p.write_bytes(b"[]")
    identity = fingerprint(p.lstat())
    p.write_bytes(b"[1]")
    with pytest.raises(ValueError):
        read_fixed(p, identity)
