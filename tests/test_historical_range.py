"""Offline acceptance of finite, source-backed historical recovery."""
from contextlib import closing
from dataclasses import replace
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import time

import pytest

from crypto_pipeline import access_breaker
from crypto_pipeline.locking import pipeline_lock
from crypto_pipeline.normalization import normalize_oi
from crypto_pipeline.parallel import historical as runner
from crypto_pipeline.parallel.historical_plan import Grant, Page, STEP, plan
from crypto_pipeline.parallel.historical_report import report
from crypto_pipeline.parallel.manifest import Roster, Slot, packed
from crypto_pipeline.parallel.storage_budget import StorageStop
from crypto_pipeline.storage.records import insert_observation
from historical_rehearsal import peer
from manifest_rehearsal import seed, T
from phase2_fixture import values

CONNECT = socket.socket.connect
START = T // STEP * STEP
NOW = START + 7 * 86400000
pytestmark = pytest.mark.skipif(os.environ.get("ENGINE_LAB_GUARDED") != "1", reason="Run scripts/offline.py test")


@pytest.fixture(autouse=True)
def literal_peer(monkeypatch):
    monkeypatch.setenv("ENGINE_LAB_LOOPBACK", "1")
    def connect(sock, addr):
        assert sock.family == socket.AF_INET and addr[0] == "127.0.0.1"
        return CONNECT(sock, addr)
    monkeypatch.setattr(socket.socket, "connect", connect)


@pytest.fixture
def root(tmp_path):
    root = tmp_path / "installed"
    slot = Slot("manifest-v1-range-tests", T, "a" * 40, "b" * 40, Roster.reviewed(20))
    meta = packed({"symbols":[json.loads(m.specification_json) for m in slot.roster.entries]}).encode()
    seed(root, slot, meta, warm=True)
    return root


def grant(root, count=25, *, dataset="oi", size=499, symbol="BTCUSDT", start=START):
    return plan(root / "data/db/market_data.sqlite3", [(symbol, dataset, start, start + count * STEP)],
                token="range-example", source="c" * 64, as_of=NOW, opens=NOW, expires=NOW + 3600000, size=size)


def batch(root, g, port, **kwargs):
    return runner.Batch(root, g, port=port, clock=lambda:NOW, **kwargs).run()


@pytest.mark.parametrize("n", [1, 25, 99, 100, 250, 499])
@pytest.mark.parametrize("dataset", ["oi", "klines"])
def test_page_route_and_native_readback(root, n, dataset):
    g = grant(root, n, dataset=dataset)
    p, = g.pages
    assert p.count == n and p.task.targets[-1] == START + (n - 1) * STEP
    assert ("startTime=" + str(START - (STEP if dataset == "klines" else 0))) in p.path
    assert ("endTime=" + str(START + (n - 1) * STEP - (dataset == "klines"))) in p.path
    assert p.task.weight == (0 if dataset == "oi" else 1 if n < 100 else 2)
    assert Grant.load(packed(g.document), g.seal) == g
    with peer(g) as (port, requests):
        assert batch(root, g, port)["state"] == "complete"
        assert batch(root, g, port)["processed"] == []
        assert [r["path"] for r in requests] == [p.path]
    sums = report(root, g)["totals"]
    assert sums["expected"] == sums["inserted"] == sums["unique_returned_keys"] == n
    assert sums["entity_bytes"] == requests[0]["entity_bytes"] and sums["unresolved"] == 0


def test_monitoring_maturity_and_immutability(root):
    with closing(sqlite3.connect(root / "data/db/market_data.sqlite3")) as db:
        db.execute("UPDATE monitoring_windows SET start_ms=? WHERE symbol='BTCUSDT' AND dataset='oi'", (START + STEP,))
        db.commit()
    g = grant(root, 501)
    assert [(p.first, p.count) for p in g.pages] == [(START + STEP, 499), (START + 500 * STEP, 1)]
    with pytest.raises(ValueError):
        g.route(Page("BTCUSDT", "oi", START, 1).task)
    with pytest.raises(ValueError):
        Grant.load(packed(g.document), "f" * 64)
    with pytest.raises(ValueError):
        grant(root, 1, symbol="UNKNOWN")
    with pytest.raises(ValueError):
        grant(root, 1, start=START + 1)
    with pytest.raises(ValueError):
        grant(root, 1, start=NOW)
    with pytest.raises(ValueError):
        grant(root, 1, size=500)
    with pytest.raises(ValueError):
        replace(g, pages=(g.pages[0], g.pages[0]))
    assert grant(root, 1, start=NOW - 600000).pages[0].count == 1


@pytest.mark.parametrize("fault", ["empty", "middle", "chunked", "same_duplicate"])
def test_omissions_and_complete_frames(root, fault):
    g = grant(root, 6)
    def change(page, rows):
        if fault == "empty":
            rows = []
        if fault == "middle":
            rows = rows[:2] + rows[3:]
        if fault == "same_duplicate":
            rows[0] = rows[1]
        return 200, "chunked" if fault == "chunked" else "fixed", rows, {}
    with peer(g, change) as (port, wire):
        done = batch(root, g, port)
        assert len(wire) == 1 and done["state"] == "complete"
    s = report(root, g)["totals"]
    absent = {"empty": 6, "middle": 1, "same_duplicate": 1, "chunked": 0}[fault]
    assert s["unresolved"] == s["new_missing_registry"] == absent
    assert s["duplicates"] == (fault == "same_duplicate")
    assert s["inserted"] + absent == 6


@pytest.mark.parametrize("fault", ["500", "501", "wrong_symbol", "wrong_period", "off_grid", "contradictory",
                                  "malformed", "truncated", "chunked-truncated", "excess_body", "429", "418", "451", "timeout"])
def test_malformed_denied_or_uncertain_stops_following_page(root, fault, monkeypatch):
    g = grant(root, 500)
    def change(page, rows):
        status, framing, headers = 200, "fixed", {}
        if fault in ("500", "501"):
            rows.extend([rows[-1]] * (int(fault) - len(rows)))
        elif fault in ("418", "429", "451"):
            status = int(fault)
            headers["Retry-After"] = "120"
        elif fault == "wrong_symbol":
            rows[0]["symbol"] = "ETHUSDT"
        elif fault == "wrong_period":
            rows[0]["timestamp"] -= STEP
        elif fault == "off_grid":
            rows[0]["timestamp"] += 1
        elif fault == "contradictory":
            rows[1] = {**rows[0], "sumOpenInterest": "100.0"}
        elif fault == "malformed":
            rows = b"["
        elif fault == "excess_body":
            rows = b" " * 196609
        else:
            framing = fault
        return status, framing, rows, headers
    if fault == "timeout":
        original = runner.Limits
        monkeypatch.setattr(runner, "Limits", lambda **kw:original(**{**kw, "io_seconds": .03}))
    with peer(g, change) as (port, records):
        with pytest.raises(runner.RecoveryStop):
            batch(root, g, port)
        with pytest.raises(runner.RecoveryStop):
            batch(root, g, port)
        assert len(records) == 1
    inspected = report(root, g)
    assert inspected["state"] == "stopped" and inspected["totals"]["inserted"] == 0
    assert inspected["totals"]["physical_gets"] == 1 and inspected["totals"]["unresolved"] == 500
    if fault in ("418", "429", "451"):
        assert access_breaker.read(root / "data/state/binance-access.json")["http_status"] == int(fault)


CHILD ="""
import json,os,sys
from pathlib import Path
from crypto_pipeline.parallel.historical import Batch
from crypto_pipeline.parallel.historical_plan import Grant
from crypto_pipeline.parallel.manifest import packed
root,record,port,at,stage=sys.argv[1:]
doc=json.loads(Path(record).read_bytes())
g=Grant.load(packed(doc['grant']),doc['seal'])
def crash(name,task,attempt):
    if name==stage:os._exit(83)
Batch(Path(root),g,port=int(port),clock=lambda:int(at),hook=crash).run()
"""


@pytest.mark.parametrize("stage", ["after_admission", "after_finalize", "after_commit", "after_ack"])
def test_process_death_and_restart(root, stage):
    g = grant(root, 3)
    envelope = root / "test-envelope.json"
    envelope.write_text(packed({"grant": g.document, "seal": g.seal}))
    with peer(g) as (port, seen):
        result = subprocess.run([sys.executable, "-c", CHILD, str(root), str(envelope), str(port), str(NOW), stage], timeout=12)
        assert result.returncode == 83
        if stage == "after_admission":
            with pytest.raises(runner.RecoveryStop, match="Uncertain"):
                batch(root, g, port)
            assert not seen and report(root, g)["totals"]["unresolved"] == 3
        else:
            assert batch(root, g, port)["state"] == "complete"
            assert batch(root, g, port)["processed"] == []
            s = report(root, g)["totals"]
            assert len(seen) == s["physical_gets"] == 1 and s["inserted"] == 3
            assert s["unbalanced_starts"] == 0 and s["locally_repaired_rows"] == (3 if stage == "after_finalize" else 0)


def test_changed_final_source_fails_closed(root):
    g = grant(root, 3)
    def interrupt(stage, task, aid):
        if stage == "after_finalize":
            raise KeyboardInterrupt()
    with peer(g) as (port, seen):
        with pytest.raises(KeyboardInterrupt):
            batch(root, g, port, hook=interrupt)
        path = next((root / "data/raw/v2").glob("*/body.json"))
        path.write_bytes(path.read_bytes().replace(b"87012", b"87013"))
        with pytest.raises((ValueError, runner.RecoveryStop)):
            batch(root, g, port)
        assert len(seen) == 1 and report(root, g)["totals"]["inserted"] == 0


@pytest.mark.parametrize("different", [False, True])
def test_original_canonical_owner_is_preserved(root, different):
    g = grant(root, 2)
    def overlap(stage, task, aid):
        if stage != "before_write":
            return
        with closing(sqlite3.connect(root / "data/db/market_data.sqlite3")) as db, db:
            raw = values(task.symbol, "oi", task.targets[0])
            if different:
                raw["sumOpenInterest"] = "1.2"
            db.execute("INSERT INTO raw_files(id,file_path,sha256,symbol,dataset,interval,retrieved_at_ms,record_count) VALUES(98,'fixture-overlap.json',?,'BTCUSDT','oi','5m',?,1)", ("a" * 64, NOW))
            insert_observation(db, "oi_observations", normalize_oi(raw, task.symbol), 98)
    with peer(g) as (port, seen):
        if different:
            with pytest.raises(runner.RecoveryStop, match="quarantined"):
                batch(root, g, port, hook=overlap)
        else:
            batch(root, g, port, hook=overlap)
        assert len(seen) == 1
    sums = report(root, g)["totals"]
    assert sums["matching"] == int(not different) and sums["conflicts"] == int(different)
    with closing(sqlite3.connect(root / "data/db/market_data.sqlite3")) as db:
        assert db.execute("SELECT raw_file_id FROM oi_observations WHERE source_timestamp_ms=?", (START,)).fetchone() == (98,)


def test_storage_quota_shared_pause_and_concurrency(root, monkeypatch):
    g = grant(root, 5)
    with peer(g) as (port, seen):
        with pipeline_lock(root / "data/db/market_data.sqlite3"), pytest.raises(RuntimeError, match="Another"):
            batch(root, g, port)
        old = runner._meter
        def low(root, key, cap):
            inst = old(root, key, cap)
            inst.free = lambda _: 0
            return inst
        with monkeypatch.context() as m:
            m.setattr(runner, "_meter", low)
            with pytest.raises(StorageStop):
                batch(root, g, port)
        assert not seen
        with pytest.raises(StorageStop):
            batch(root, g, port)


def test_expired_grant_and_denied_predecessor(root):
    g = grant(root, 3)
    with peer(g) as (port, seen):
        with pytest.raises(runner.RecoveryStop):
            runner.Batch(root, g, port=port, clock=lambda:g.expires).run()
        assert not seen


def test_shared_breaker_prevents_any_request(root):
    g = grant(root, 3)
    access_breaker.save({"version": 1, "suspended": True, "http_status": 451, "reason": "test suspension", "first_detected_at": "2026-11-17T22:35:00Z"}, root / "data/state/binance-access.json")
    with peer(g) as (port, seen):
        with pytest.raises(runner.RecoveryStop):
            batch(root, g, port)
        assert not seen


def test_eight_page_batch_then_tail(root):
    g = grant(root, 9, size=1)
    with peer(g) as (port, seen):
        assert batch(root, g, port)["next_page"] == 8 and len(seen) == 8
        assert batch(root, g, port)["next_page"] == 9 and len(seen) == 9
        assert batch(root, g, port)["processed"] == [] and len(seen) == 9


@pytest.mark.parametrize("which", ["batch", "aggregate"])
def test_distinct_owned_storage_caps_stop_before_get(root, monkeypatch, which):
    from crypto_pipeline.parallel import storage_budget
    g = grant(root, 4)
    growth = storage_budget.owned_growth
    def injected(base, current):
        cap = runner.BATCH_BYTES if which == "batch" else runner.TOTAL_BYTES
        # Aggregate meter includes its child's receipt. Batch meter has no such child.
        is_aggregate = any(name.startswith("batch_meter/") for name in current)
        if is_aggregate == (which == "aggregate"):
            return cap
        return growth(base, current)
    monkeypatch.setattr(storage_budget, "owned_growth", injected)
    with peer(g) as (port, records):
        with pytest.raises(StorageStop):
            batch(root, g, port)
        assert not records
        with pytest.raises((StorageStop, runner.RecoveryStop)):
            batch(root, g, port)


def test_weight_observed_on_shared_ledger_stops_next_request(root):
    g = grant(root, 2, size=1, dataset="klines")
    def headers(page, rows):
        return 200, "fixed", rows, {"X-MBX-USED-WEIGHT-1M": "1800"}
    with peer(g, headers) as (port, requests):
        with pytest.raises(runner.RecoveryStop, match="Admission withheld"):
            batch(root, g, port)
        assert len(requests) == 1
    s = report(root, g)["totals"]
    assert s["ip_weight"] == 1 and s["unresolved"] == 1


@pytest.mark.parametrize("stage", ["before_write", "before_ack"])
def test_explicit_settlement_from_saved_source_without_transport(root, stage):
    g = grant(root, 4, size=2)
    def fail(event, task, aid):
        if event == stage:
            raise RuntimeError("injected storage/ack interruption")
    with peer(g) as (port, requests):
        with pytest.raises(runner.RecoveryStop):
            batch(root, g, port, hook=fail)
        detail = report(root, g)
        aid = detail["pages"][0]["attempt"]
        with pytest.raises(runner.RecoveryStop):
            runner.Batch(root, g, port=port, clock=lambda:NOW).settle_copy("bad-attempt")
        settled = runner.Batch(root, g, port=port, clock=lambda:NOW).settle_copy(aid)
        assert settled["inserted"] == 2 and settled["wire"] == 1  # Original wire evidence.
        assert batch(root, g, port)["state"] == "settled" and len(requests) == 1
    sums = report(root, g)["totals"]
    assert sums["unresolved"] == 2 and sums["physical_gets"] == 1
    assert sums["locally_repaired_rows"] == (2 if stage == "before_write" else 0)


def test_new_native_registration_between_batches_stops_before_request(root):
    g = grant(root, 10, size=1)
    with peer(g) as (port, requests):
        assert batch(root, g, port)["next_page"] == 8
        with closing(sqlite3.connect(root / "data/db/market_data.sqlite3")) as db, db:
            db.execute("UPDATE contracts SET price_tick='999' WHERE symbol='BTCUSDT'")
        with pytest.raises(ValueError, match="Native contract"):
            batch(root, g, port)
        assert len(requests) == 8


def test_retention_expired_at_admission_and_cli_immutable_status(root, capsys):
    from crypto_pipeline.parallel.historical_cli import main
    base = grant(root, 2)
    late = START + 31 * 86400000
    g = replace(base, as_of=late, opens=late, expires=late + 300000)
    envelope = root / "grant.json"
    envelope.write_text(packed({"grant": g.document, "seal": g.seal}))
    with peer(g) as (port, records):
        with pytest.raises(runner.RecoveryStop, match="retention"):
            runner.Batch(root, g, port=port, clock=lambda:late).run()
        assert records == []
    main(["status", str(root), str(envelope), "--seal", g.seal])
    status = json.loads(capsys.readouterr().out)
    assert status["state"] == "stopped" and status["totals"]["unresolved"] == 2


def test_production_mode_cannot_borrow_rehearsal_authority(root):
    g = replace(grant(root, 1), environment="production")
    with pytest.raises(ValueError):
        runner.Batch(root, g, port=1234)
    with pytest.raises(ValueError):
        runner.Batch(root, g, authority=object())


def test_already_present_and_saved_repair_defer_network(root):
    first = grant(root, 1)
    second = replace(first, token="range-second")
    with peer(first) as (port, requests):
        batch(root, first, port)
        result = batch(root, second, port)
        assert result["processed"][0]["outcome"] == "already_present" and len(requests) == 1
    assert not grant(root, 1).pages


def test_tls_shape_and_framing_against_test_certificate(root, monkeypatch):
    import ssl
    from crypto_pipeline.parallel import http_adapter
    from test_binding_tls import tls_peer
    g = replace(grant(root, 25), environment="production")
    events = []
    adapter = runner.HistoricalTLS(lambda aid, kind, **info:events.append((kind, info)), None, g)
    original = ssl.create_default_context
    directory = Path(os.environ["ENGINE_LAB_ROOT"]) / "tls"
    monkeypatch.setattr(ssl, "create_default_context", lambda:original(cafile=str(directory / "server.crt")))
    with tls_peer(directory) as (port, names, requests):
        monkeypatch.setattr(http_adapter, "resolve_once", lambda deadline:(socket.AF_INET, ("127.0.0.1", port)))
        task = g.pages[0].task
        reply = adapter(task, time.monotonic() + 4, "unit")
        assert reply.body.read(8) == b"[]" and not reply.body.read(8)
        reply.body.close()
    assert names == [http_adapter.HOST] and requests == ["GET " + g.route(task) + " HTTP/1.1"]
    assert [k for k, _ in events][:2] == ["before_connect", "http_start"]
    with pytest.raises(ValueError):
        adapter.check(time.monotonic() + 1, "unit")


def test_approved_incident_token_and_file_identity(root, tmp_path, monkeypatch):
    import hashlib
    import plistlib
    from crypto_pipeline.parallel import historical_access as gate
    g = replace(grant(root, 25), environment="production")
    backup = tmp_path / "backup"
    incident = backup / "data/state/binance-access.json"
    incident.parent.mkdir(parents=True)
    previous = dict(version=1, suspended=True, first_run_id="original", first_detected_at="2026-11-17T22:35:00Z",
                    http_status=451, reason="synthetic saved suspension")
    access_breaker.save(previous, incident)
    (root / "data/state/operator-paused").touch()
    approval = tmp_path / "approval.json"
    doc = dict(scope="one supervised historical batch", operator_approval="unit-test only", access_decision="fixture",
               seal=g.seal, token=g.token, root=str(root), backup=str(backup), incident_sha256=gate.file_hash(incident),
               clearance_run_id="synthetic-clearance")
    approval.write_text(packed(doc))
    approval.chmod(0o600)
    auth = gate.Authority(approval, hashlib.sha256(approval.read_bytes()).hexdigest())
    job = tmp_path / "fixture.plist"
    job.write_bytes(plistlib.dumps({"WorkingDirectory":str(root)}))
    monkeypatch.setattr(gate, "legacy_jobs", lambda: [job, job])
    assert auth.installed_root() == root
    for token in ("other-token", "synthetic-clearance"):
        access_breaker.save(dict(previous, suspended=False, cleared_at="synthetic", cleared_run_id=token),
                            root / "data/state/binance-access.json")
        if token == "synthetic-clearance":
            auth.check_access(root, g)
        else:
            with pytest.raises(ValueError, match="another grant"):
                auth.check_access(root, g)
    approval.chmod(0o644)
    with pytest.raises(ValueError, match="owner-only"):
        auth.document()
    approval.chmod(0o600)
    approval.write_text(packed({**doc, "token":"changed"}))
    with pytest.raises(ValueError, match="bytes changed"):
        auth.document()


def test_newer_deny_and_ambiguous_source_block_settlement(root):
    g = grant(root, 2)
    def denied(page, rows):
        return 451, "fixed", [], {}
    with peer(g, denied) as (port, seen):
        with pytest.raises(runner.RecoveryStop):
            batch(root, g, port)
        aid = report(root, g)["pages"][0]["attempt"]
        with pytest.raises(runner.RecoveryStop, match="write or acknowledgement"):
            runner.Batch(root, g).settle_copy(aid)
        assert len(seen) == 1 and access_breaker.read(root / "data/state/binance-access.json")["suspended"]


def test_existing_owner_hash_changed_between_planning_and_admission(root):
    first = grant(root, 1)
    with peer(first) as (port, seen):
        batch(root, first, port)
        path = next((root / "data/raw/v2").glob("*/body.json"))
        path.write_bytes(path.read_bytes().replace(b"87012", b"87013"))
        with pytest.raises(runner.RecoveryStop, match="digest"):
            batch(root, replace(first, token="range-other"), port)
        assert len(seen) == 1
