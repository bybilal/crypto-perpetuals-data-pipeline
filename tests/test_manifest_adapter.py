"""Manifest-only one-shot rehearsals. Every socket is literal IPv4 loopback."""

from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import sys
import threading
import time

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"lab"))
from manifest_rehearsal import Replay, T, encoded, seed, server
from crypto_pipeline import access_breaker
from crypto_pipeline.locking import pipeline_lock
from crypto_pipeline.parallel import journal as j, manifest_slot as m, one_slot
from crypto_pipeline.parallel.engine import repair
from crypto_pipeline.parallel.http_adapter import Transport, url_path
from crypto_pipeline.parallel.manifest import METADATA, Roster, Slot, STEP
from crypto_pipeline.parallel.manifest_readback import project, publish, publication, read_api

pytestmark = pytest.mark.skipif(os.environ.get("ENGINE_LAB_GUARDED") != "1", reason="Run under lab/guard")
CONNECT = socket.socket.connect
TEST_PIN = ("a"*40, "b"*40)


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    monkeypatch.setenv("ENGINE_LAB_LOOPBACK", "1")
    def connect(sock, address):
        assert sock.family == socket.AF_INET and address[0] == "127.0.0.1"
        return CONNECT(sock, address)
    monkeypatch.setattr(socket.socket, "connect", connect)
    # This test release identity is validated again with actual Git in the pinned acceptance run.
    monkeypatch.setattr(m, "source_identity", lambda:TEST_PIN)


def plan(n=2, slot=T, token="manifest-v1-isolated-test"):
    return Slot(token, slot, *TEST_PIN, Roster.reviewed(n))


def lab(root, p, warm=True):
    replay = Replay(p)
    seed(root, p, replay.metadata, warm=warm)
    assert m.prepare(root, p, now=lambda:p.utc_ms-1000) == "prepared"
    return replay


def execute(root, p, peer, hook=lambda *_:None):
    with server(peer) as port:
        return m.dispatch(root, p, loopback_port=port, now=lambda:p.utc_ms, hook=hook)


@pytest.mark.parametrize("n", [2, 5, 10, 20])
@pytest.mark.parametrize("warm", [False, True], ids=["cold", "warm"])
def test_complete_prefix(tmp_path, n, warm):
    p = plan(n)
    peer = lab(tmp_path, p, warm)
    result = execute(tmp_path, p, peer)
    doc = project(tmp_path, p, peer.origins)
    assert result["state"] == "finished" and doc["counts"] == {"inserted":50*n}
    assert len(set(peer.seen)) == len(peer.seen) == len(doc["wire"]) == 2*n+int(not warm)
    if not warm:
        assert peer.seen[0] == p.route(METADATA)
    assert sum(w["reserved_bytes"] for w in doc["wire"]) <= p.budgets["collection_bytes"]
    assert all(row["saved_bytes_verified"] and row["consumer_ready"] for row in doc["periods"])
    assert execute(tmp_path, p, peer) == {"state":"finished", "new_dispatch":False}


@pytest.mark.parametrize("n", [0, 3, 19, 21, True])
def test_exact_sizes(n):
    with pytest.raises(ValueError):
        Roster.reviewed(n)


def test_identity_period_grace_and_legacy_routes():
    p = plan()
    legacy = one_slot.targets(T)
    assert len(legacy) == 5 and all(p.route(t) == url_path(t) for t in legacy)
    assert p.ends("klines")[-1] == T-60000 and p.ends("oi")[-1] == T-660000
    assert p.route(legacy[1]).endswith(f"startTime={p.ends('klines')[0]-STEP}&endTime={p.ends('klines')[-1]-1}&limit=25")
    with pytest.raises(ValueError):
        p.route(replace(legacy[0], targets=legacy[0].targets[1:]))
    with pytest.raises(ValueError):
        p.route(replace(legacy[0], symbol="ETHUSDT"))
    with pytest.raises(ValueError):
        url_path(plan(5).tasks[-1])
    with pytest.raises(ValueError):
        replace(p, roster=replace(p.roster, entries=p.roster.entries[::-1]))
    with pytest.raises(ValueError):
        replace(p, roster=replace(p.roster, entries=(p.roster.entries[0],)*2))
    with pytest.raises(ValueError):
        replace(p, token="synthetic-wrong-namespace")
    with pytest.raises(ValueError):
        Transport(lambda *_:None, scope=p)
    with pytest.raises(ValueError):
        Transport(lambda *_:None, 1, p).check(1, "x")
    with pytest.raises(ValueError):
        replace(p, utc_ms=T+1)
    pepe = p.roster.entries[1]
    assert pepe.base == "1000PEPE" and json.loads(pepe.specification_json)["contractSize"] is None


@pytest.mark.parametrize("fault", ["duplicate", "changed", "missing", "base", "status", "filters", "margin"])
def test_bad_cold_metadata_stops_before_market(tmp_path, fault):
    p = plan(5)
    peer = lab(tmp_path, p, False)
    def change(s, d, data):
        response = json.loads(data)
        v = response["symbols"]
        if fault == "duplicate":
            v.append(v[0])
        elif fault == "missing":
            v.pop(0)
        elif fault == "filters":
            v[0]["filters"][0]["invalid"] = True
        else:
            v[0][{"changed":"pricePrecision", "base":"baseAsset", "status":"status", "margin":"marginAsset"}[fault]] = "wrong"
        return 200, {}, encoded(response)
    peer.fault = change
    result = execute(tmp_path, p, peer)
    assert result["state"] == "partial" and peer.seen == [p.route(METADATA)]
    assert not any(x["canonical_present"] for x in project(tmp_path, p)["periods"])


@pytest.mark.parametrize("invalid", ["missing_scope", "wrong_native", "cache_sha", "warm_spec", "revision", "seal"])
def test_preflight_without_transport(tmp_path, invalid):
    p = plan(5)
    peer = lab(tmp_path, p)
    db = tmp_path/"data/db/market_data.sqlite3"
    f = tmp_path/"data/raw/fixture-enrolment.json"
    if invalid == "missing_scope":
        with j.connection(db, write=True) as c:
            c.execute("DELETE FROM monitoring_windows WHERE symbol='SOLUSDT'")
    elif invalid == "wrong_native":
        with j.connection(db, write=True) as c:
            c.execute("UPDATE contracts SET base_asset_id='binance_usdm:BTC' WHERE symbol='SOLUSDT'")
    elif invalid == "cache_sha":
        f.write_bytes(b"{}")
    elif invalid == "warm_spec":
        obj = json.loads(f.read_bytes())
        obj["symbols"][0]["status"] = "BREAK"
        blob = encoded(obj)
        f.write_bytes(blob)
        with j.connection(db, write=True) as c:
            c.execute("UPDATE metadata_sources SET sha256=?", (hashlib.sha256(blob).hexdigest(),))
    elif invalid == "revision":
        p = replace(p, tree="c"*40)
    else:
        p = replace(p, roster=Roster.reviewed(2))
    with pytest.raises((ValueError, sqlite3.IntegrityError)):
        execute(tmp_path, p, peer)
    assert not peer.seen


@pytest.mark.parametrize("fault", ["wrong_symbol", "wrong_dataset", "wrong_period", "off_grid", "unfinished",
    "invalid_200", "too_large", "premature_eof", "encoding", "redirect", "empty", "truncated_page"])
def test_page_failures(tmp_path, fault):
    p = plan()
    peer = lab(tmp_path, p)
    ds = "klines" if fault == "unfinished" else "oi"
    def change(sym, kind, data):
        if (sym, kind) != ("BTCUSDT", ds):
            return 200, {}, data
        rows = json.loads(data)
        if fault == "wrong_symbol":
            rows[0]["symbol"] = "SOLUSDT"
        elif fault == "wrong_dataset":
            return 200, {}, encoded([["not an OI object"]])
        elif fault == "wrong_period":
            rows[0]["timestamp"] -= STEP
        elif fault == "off_grid":
            rows[0]["timestamp"] += 1
        elif fault == "unfinished":
            rows[-1][0] += STEP
            rows[-1][6] += STEP
        elif fault == "invalid_200":
            return 200, {}, b'{"code":-42}'
        elif fault == "too_large":
            return 200, {"Content-Length":"196609"}, b""
        elif fault == "premature_eof":
            return 200, {"Content-Length":str(len(data)+1)}, data
        elif fault == "encoding":
            return 200, {"Content-Encoding":"gzip"}, data
        elif fault == "redirect":
            return 302, {"Location":"/never-follow"}, b""
        elif fault == "empty":
            rows = []
        elif fault == "truncated_page":
            rows = rows[:3]
        return 200, {}, encoded(rows)
    peer.fault = change
    execute(tmp_path, p, peer)
    doc = project(tmp_path, p)
    assert len(peer.seen) == len(set(peer.seen)) == 4 and doc["counts"]["inserted"] >= 75
    expected = {"empty":25, "truncated_page":22}.get(fault)
    if expected:
        assert doc["counts"]["omitted"] == expected
    else:
        assert doc["counts"]["request_failed"] == 25


@pytest.mark.parametrize("status", [429, 418, 401, 403, 451])
def test_shared_stop(tmp_path, status):
    p = plan(10)
    peer = lab(tmp_path, p)
    peer.fault = lambda *_:(status, {"Retry-After":"60"}, b"")
    execute(tmp_path, p, peer)
    assert len(peer.seen) == 1
    assert access_breaker.read(tmp_path/"data/state/binance-access.json")["suspended"]
    execute(tmp_path, p, peer)
    assert len(peer.seen) == 1


@pytest.mark.parametrize("failure", ["lock", "expired", "cancel", "full_disk", "io_timeout", "dns_like"])
def test_spent_or_withheld(tmp_path, monkeypatch, failure):
    p = plan()
    peer = lab(tmp_path, p)
    if failure == "lock":
        with pipeline_lock(tmp_path/"data/db/market_data.sqlite3"):
            assert execute(tmp_path, p, peer)["state"] == "lock_busy"
    elif failure == "expired":
        with server(peer) as port:
            assert m.dispatch(tmp_path, p, loopback_port=port, now=lambda:T+135000)["state"] == "outside_window"
    elif failure == "cancel":
        def interrupt(*_):
            raise KeyboardInterrupt
        with pytest.raises(KeyboardInterrupt):
            execute(tmp_path, p, peer, interrupt)
    elif failure == "full_disk":
        original = m.shutil.disk_usage
        monkeypatch.setattr(m.shutil, "disk_usage", lambda p:original(p)._replace(free=4*1024**3))
        execute(tmp_path, p, peer)
    else:
        original = Transport.exchange
        def fail(self, symbol, ds, *args):
            if symbol == "BTCUSDT" and ds == "oi":
                if failure == "io_timeout":
                    raise TimeoutError("injected clock deadline")
                raise ConnectionError("injected resolver failure, no DNS call")
            return original(self, symbol, ds, *args)
        monkeypatch.setattr(Transport, "exchange", fail)
        execute(tmp_path, p, peer)
    assert len(peer.seen) == (3 if failure in ("io_timeout", "dns_like") else 0)
    before = list(peer.seen)
    assert not execute(tmp_path, p, peer)["new_dispatch"] and before == peer.seen


@pytest.mark.parametrize("phase", ["before_write", "before_ack", "before_finalize", "after_finalize"])
def test_local_durability_faults(tmp_path, phase):
    p = plan()
    peer = lab(tmp_path, p)
    def fail(stage, t, aid):
        if stage == phase and t and (t.symbol, t.dataset) == ("BTCUSDT", "oi"):
            raise OSError("injected durability boundary")
    execute(tmp_path, p, peer, fail)
    doc = project(tmp_path, p)
    if phase in ("before_write", "before_ack"):
        expected = "write_failed_preserved" if phase == "before_write" else "commit_unconfirmed"
        assert doc["counts"][expected] == 25
        one = next(x for x in doc["periods"] if x["status"] == expected)
        ctx = m.context(tmp_path, p, 1, now=lambda:T, hook=lambda *_:None)
        done = repair(ctx, "local-proof", attempt=one["attempt"], readback=phase == "before_ack")
        assert done["refetches"] == 0
        assert project(tmp_path, p)["counts"]["stored_repaired"] == 25
    else:
        assert any(not item["consumer_ready"] for item in doc["periods"])


@pytest.mark.parametrize("stage", ["fsync", "rename"])
def test_real_filesystem_call_failure(tmp_path, monkeypatch, stage):
    p = plan()
    peer = lab(tmp_path, p)
    if stage == "rename":
        original = Path.rename
        def rename(path, dest):
            if path.parent.name == "v2" and path.name.startswith("."):
                raise OSError("injected rename failure")
            return original(path, dest)
        monkeypatch.setattr(Path, "rename", rename)
    else:
        original = os.fsync
        def fsync(fd):
            import stat
            if threading.current_thread() is not threading.main_thread() and stat.S_ISREG(os.fstat(fd).st_mode):
                raise OSError("injected fsync failure")
            return original(fd)
        monkeypatch.setattr(os, "fsync", fsync)
    execute(tmp_path, p, peer)
    assert len(peer.seen) == 1
    assert not any(r["canonical_committed"] for r in project(tmp_path, p)["periods"])
    assert len(list((tmp_path/"data/raw/v2").glob("*/receipt.json"))) == (1 if stage == "rename" else 0)
    assert not execute(tmp_path, p, peer)["new_dispatch"]


def test_reported_rate_headroom_controls_all_symbols(tmp_path):
    p = plan(10)
    peer = lab(tmp_path, p)
    def weighted(sym, ds, data):
        return 200, {"X-MBX-USED-WEIGHT-1M":"1800"}, data
    peer.fault = weighted
    def stop_after_oi(stage, task, aid):
        if stage == "after_handoff" and len(peer.seen) == 10:
            # End the deterministic experiment after all zero-weight OI calls.
            (tmp_path/"data/state/evidence-stop").touch()
    execute(tmp_path, p, peer, stop_after_oi)
    assert len(peer.seen) == 10 and all("openInterestHist" in path for path in peer.seen)
    with j.connection(tmp_path/"data/state/dispatch.sqlite3") as c:
        assert c.execute("SELECT max(weight) FROM weight_readings").fetchone()[0] == 1800


def test_overlap_conflict_and_pinned_reader(tmp_path):
    p = plan(5)
    peer = lab(tmp_path, p)
    execute(tmp_path, p, peer)
    rev = publish(tmp_path, p)
    first = publication(tmp_path, rev)
    p2 = plan(5, T+STEP, "manifest-v1-next-overlap")
    other = Replay(p2)
    def conflict(s, d, data):
        if (s, d) == ("ETHUSDT", "oi"):
            rows = json.loads(data)
            rows[0]["sumOpenInterest"] = "9.01234567890123456789"
            data = encoded(rows)
        return 200, {}, data
    other.fault = conflict
    m.prepare(tmp_path, p2, now=lambda:p2.utc_ms-1000)
    attempted = threading.Event()
    release = threading.Event()
    def hold(stage, task, aid):
        if stage == "before_commit" and not attempted.is_set():
            attempted.set()
            assert release.wait(4)
    result = []
    thread = threading.Thread(target=lambda:result.append(execute(tmp_path, p2, other, hold)))
    thread.start()
    try:
        assert attempted.wait(4) and publication(tmp_path, rev) == first
        from fastapi.testclient import TestClient
        reader = TestClient(read_api(tmp_path))
        prefix = "/v1/publications/" + rev
        for route in ("/fleet", "/contracts/BTCUSDT", f"/contracts/BTCUSDT/oi/{p.ends('oi')[-1]}"):
            assert reader.get(prefix + route).json()["revision"] == rev
    finally:
        release.set()
        thread.join(8)
    assert result and not thread.is_alive()
    nextrev = publish(tmp_path, p2)
    second = publication(tmp_path, nextrev)
    assert second["counts"] == {"matching":239, "inserted":10, "conflict":1}
    bad = next(x for x in second["periods"] if x["status"] == "conflict")
    assert bad["owner_id"] != bad["raw_id"] and not bad["incoming_matches_owner"] and bad["owner_bytes_and_values_match"]
    assert publication(tmp_path, rev) == first
    client = TestClient(read_api(tmp_path))
    base = f"/v1/publications/{nextrev}"
    assert client.get(base+"/fleet").json()["contracts"]["ETHUSDT"]["conflict"] == 1
    cell = client.get(base+"/contracts/ETHUSDT").json()["cells"]
    assert any(r["status"] == "conflict" and r["owner_id"] == bad["owner_id"] for r in cell)
    assert client.get(base+f"/contracts/ETHUSDT/oi/{bad['end_ms']}").json()["period"] == bad
    assert client.get("/v1/publications/"+"0"*64+"/fleet").status_code == 404


@pytest.mark.parametrize("conflicting", [False, True], ids=["matching", "conflicting"])
def test_repeated_market_member_has_one_target_owner(tmp_path, conflicting):
    slot = plan()
    peer = lab(tmp_path, slot)
    def repeat(symbol, dataset, data):
        if (symbol, dataset) == ("BTCUSDT", "oi"):
            rows = json.loads(data)
            rows[1] = dict(rows[0])
            if conflicting:
                rows[1]["sumOpenInterest"] = "0.1234567890123456789"
            data = encoded(rows)
        return 200, {}, data
    peer.fault = repeat
    execute(tmp_path, slot, peer)
    result = project(tmp_path, slot)
    if conflicting:
        assert result["counts"] == {"inserted": 75, "request_failed": 25}
    else:
        assert result["counts"] == {"inserted": 99, "omitted": 1}
        first = result["periods"][0]
        assert first["consumer_ready"] and first["returned_member_count"] == 2
        assert result["periods"][1]["returned_member_count"] == 0


def test_tampered_receipt_cannot_publish_ready(tmp_path):
    slot = plan()
    peer = lab(tmp_path, slot)
    execute(tmp_path, slot, peer)
    before = project(tmp_path, slot)["periods"][0]
    assert before["receipt_verified"] and before["consumer_ready"]
    path = (tmp_path / before["incoming_path"]).with_name("receipt.json")
    receipt = json.loads(path.read_text())
    receipt["transport"]["request_path"] = "/unrelated-page"
    path.write_text(json.dumps(receipt))
    after = project(tmp_path, slot)["periods"][0]
    assert after["saved_bytes_verified"] and after["canonical_present"]
    assert after["receipt_verified"] is False and after["consumer_ready"] is False


def test_overdue_claim_inspection_has_no_side_effects(tmp_path):
    slot = plan()
    peer = lab(tmp_path, slot)
    def interrupt(phase, task, attempt):
        if phase == "manifest_claimed":
            raise KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        execute(tmp_path, slot, peer, interrupt)
    assert not m.inspect_slot(tmp_path, slot, now=lambda: T + 164999)["review_required"]
    overdue = m.inspect_slot(tmp_path, slot, now=lambda: T + 165000)
    assert overdue["review_required"] and overdue["state"] == "claimed"
    assert overdue["reserved_starts"] == len(peer.seen) == 0
    assert execute(tmp_path, slot, peer) == {"state": "claimed", "new_dispatch": False}
