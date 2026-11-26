import hashlib
import io
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit, parse_qs

import pytest

from crypto_pipeline import binance, collection_window, cycle_collector as worker, cycle_migration
from crypto_pipeline.storage import loader, migrations


def test_regular_cycles_reuse_verified_metadata(tmp_path, monkeypatch):
    db = tmp_path / "market.sqlite3"
    raw, logs = tmp_path / "raw", tmp_path / "logs"
    for module in (worker, loader):
        monkeypatch.setattr(module, "PROJECT_ROOT", tmp_path)
    with closing(sqlite3.connect(db)) as c:
        migrations.apply_migrations(c)
        cycle_migration.migrate(c)
    calls = []
    def transport(url, **kwargs):
        parts = urlsplit(url)
        name = "exchangeInfo"
        if not parts.path.endswith(name):
            symbol = parse_qs(parts.query)["symbol"][0]
            name = symbol + ("_oi" if parts.path.endswith("openInterestHist") else "_klines")
        calls.append(name)
        return io.BytesIO((Path(__file__).parent / "fixtures" / (name+".json")).read_bytes())
    monkeypatch.setattr(binance, "urlopen", transport)
    def run(token):
        return worker.run(db, raw, logs, token, trigger="launchd")
    fixture_state = tmp_path / "fixture-access.json"
    monkeypatch.setattr(worker.access_breaker, "STATE_PATH", fixture_state)
    fixture_state.write_text(json.dumps(dict(version=1,suspended=False,cleared_run_id="fixture")))
    first = run("first")
    second = run("second")
    assert first["outcome"] == second["outcome"] == "succeeded"
    assert calls.count("exchangeInfo") == 1 and len(calls) == 9
    assert run("second")["duplicate"] and len(calls) == 9
    with closing(sqlite3.connect(db)) as c:
        sid, path, digest, fetched = c.execute("SELECT id,file_path,sha256,retrieved_at_ms FROM metadata_sources").fetchall()[0]
        assert c.execute("SELECT COUNT(*) FROM metadata_sources").fetchone() == (1,)
        assert c.execute("SELECT DISTINCT source_id FROM contracts").fetchall() == [(sid,)]
        assert c.execute("SELECT outcome FROM collection_tasks WHERE cycle_id=? AND dataset='metadata'",(second["cycle_id"],)).fetchone() == ("skipped",)
        assert c.execute("SELECT count(*) FROM collection_responses WHERE cycle_id=?",(second["cycle_id"],)).fetchone() == (4,)
        assert not c.execute("SELECT 1 FROM collection_captures WHERE cycle_id=? AND dataset='metadata'",(second["cycle_id"],)).fetchall()
        run_id, = c.execute("SELECT run_id FROM collection_run_links WHERE cycle_id=?",(second["cycle_id"],)).fetchone()
        hit, = [x for x in map(json.loads,(logs/(run_id+".jsonl")).read_text().splitlines()) if x["event"]=="cache_hit"]
        assert (hit["metadata_source_id"],hit["sha256"],hit["retrieved_at_ms"]) == (sid,digest,fetched)
        original = (tmp_path/path).read_bytes()
        assert hashlib.sha256(original).hexdigest() == digest
        assert worker.cached_metadata(c,raw,fetched+worker.METADATA_TTL_MS-1)
        assert worker.cached_metadata(c,raw,fetched+worker.METADATA_TTL_MS) is None
        assert worker.cached_metadata(c,raw,fetched-1) is None
        (tmp_path/path).write_bytes(b"changed")
        with pytest.raises(ValueError, match="SHA-256"):
            worker.cached_metadata(c,raw,fetched+1)
        (tmp_path/path).unlink()
        assert worker.cached_metadata(c,raw,fetched+1) is None
        assert not c.execute("pragma foreign_key_check").fetchall()
        (tmp_path/path).write_bytes(original)
    refreshed = worker.run(db,raw,logs,"expired",trigger="launchd",
                           clock=lambda: fetched + worker.METADATA_TTL_MS)
    assert refreshed["outcome"]=="succeeded" and calls.count("exchangeInfo")==2
    with closing(sqlite3.connect(db)) as c:
        assert c.execute("SELECT COUNT(*) FROM metadata_sources").fetchone()==(2,)
        assert c.execute("SELECT sha256 FROM metadata_sources WHERE id=?",(sid,)).fetchone()==(digest,)
        assert c.execute("SELECT count(*) FROM run_sources WHERE metadata_source_id=?",(sid,)).fetchone()==(1,)


def test_clock_and_storage_boundaries():
    first = 1800060
    baseline = collection_window.RESERVE + collection_window.BUDGET * 2
    decide = lambda second, free=baseline: collection_window.admission(first,first+second,baseline,free)
    assert [decide(t)[0] for t in (0,59,300,1559)] == [first, first, first+300, first+1500]
    assert all(decide(t)[1]=="outside_window" for t in (-1,60,1560,1800))
    assert decide(300,baseline-collection_window.BUDGET)[1] == "disk_budget"
    with pytest.raises(ValueError):
        collection_window.admission(first,first,100,100)


def test_window_entry_fails_closed_and_delivers_slot_identity(tmp_path, monkeypatch):
    from sys import argv
    from types import SimpleNamespace
    from unittest.mock import Mock

    first = 1800060
    free = collection_window.RESERVE + 2*collection_window.BUDGET
    monkeypatch.setattr(collection_window, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(collection_window.shutil, "disk_usage", lambda path: SimpleNamespace(free=free))
    monkeypatch.setattr("sys.argv", [argv[0], "--first-slot", str(first), "--baseline-free", str(free)])
    worker_call = Mock(return_value={"outcome":"succeeded"})
    monkeypatch.setattr(worker, "run", worker_call)
    monkeypatch.setattr(collection_window, "time_ns", lambda: (first+1800)*10**9)
    assert collection_window.main()==0
    worker_call.assert_not_called()
    monkeypatch.setattr(collection_window, "time_ns", lambda: (first+4)*10**9)
    with pytest.raises(RuntimeError, match="unavailable"):
        collection_window.main()
    collection_window.access_breaker.save(dict(version=1,suspended=False,cleared_run_id="fixture"))
    assert collection_window.main()==0
    worker_call.assert_called_once_with(tmp_path/"data/db/market_data.sqlite3",tmp_path/"data/raw",
                                       tmp_path/"logs",f"launchd:window-{first}",trigger="launchd")
