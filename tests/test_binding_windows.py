"""Supervised production-binding acceptance using the real pipeline, local sockets and scratch copies."""

from contextlib import closing
from dataclasses import replace
import json
import os
from pathlib import Path
import plistlib
import sqlite3
import sys
import threading

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab"))
from test_canary_transport import local_only  # literal IPv4 loopback only
from binding_fixture import FIRST, TEST_PINS, change_peer, fixture_clear, peer_for, predecessor, server, window
from crypto_pipeline import access_breaker
from crypto_pipeline.locking import pipeline_lock
from crypto_pipeline.parallel import binding_gates as gates, manifest_slot as m, one_slot, production_binding as b
from crypto_pipeline.parallel.bound_window import Window, checked_root, file_hash
from crypto_pipeline.parallel.manifest import STEP
from crypto_pipeline.parallel.manifest_readback import publication, readonly

pytestmark = pytest.mark.skipif(os.environ.get("ENGINE_LAB_GUARDED") != "1", reason="Run with the offline lab guard")


@pytest.fixture(autouse=True)
def fixed_pin(monkeypatch, local_only):
    monkeypatch.setenv("ENGINE_LAB_LOOPBACK", "1")
    monkeypatch.setattr(m, "source_identity", lambda: TEST_PINS)


@pytest.fixture
def site(tmp_path):
    root = tmp_path / "runtime"
    predecessor(root)
    plan = window(root)
    peer = peer_for(plan, FIRST)
    with server(peer) as port:
        dep = gates.Deployment(root, "binding-rehearsal", port)
        yield dep, plan, peer


def arm(site, dest):
    dep, plan, _ = site
    return b.prepare(dep, plan, plan.seal, dest, now=lambda: plan.first_ms - 1000)


def enable(site):
    dep, plan, _ = site
    fixture_clear(dep.root)
    return b.control(dep, plan.identity, plan.seal, "enable", now=lambda: plan.first_ms - 100)


def run_slot(site, at=None, hook=lambda *_: None):
    dep, plan, _ = site
    return b.tick(dep, plan.identity, plan.seal, now=lambda: at or plan.first_ms, hook=hook)


def test_two_to_twenty_source_ownership_and_restore(site, tmp_path):
    dep, plan, peer = site
    root = dep.root
    before = one_slot.incident(root).read_bytes()
    prepared = arm(site, tmp_path / "backup")
    assert len(prepared["registered"]) == 18 and not peer.seen
    for name, digest in prepared["backup"]["files"].items():
        assert file_hash(tmp_path / "backup" / name) == digest
    assert run_slot(site)["state"] == "prepared"
    with pytest.raises(ValueError, match="clearance"):
        b.control(dep, plan.identity, plan.seal, "enable", now=lambda: FIRST)
    enable(site)
    result = run_slot(site)
    assert result["state"] == "finished" and result["consumer_ready"] == 1000
    assert result["physical_starts"] == len(peer.seen) == 41
    assert run_slot(site)["new_dispatch"] is False and len(peer.seen) == 41
    doc = publication(root, result["publication"])
    assert doc["environment"] == "binding-rehearsal"
    from fastapi.testclient import TestClient
    from crypto_pipeline.parallel.manifest_readback import read_api
    with TestClient(read_api(root)) as client:
        base = "/v1/publications/" + result["publication"]
        fleet = client.get(base + "/fleet").json()
        assert fleet["environment"] == "binding-rehearsal" and len(fleet["contracts"]) == 20
        assert len(client.get(base + "/contracts/ETHUSDT").json()["cells"]) == 50
        period = next(p for p in doc["periods"] if p["symbol"]=="ETHUSDT" and p["dataset"]=="oi")
        url = base + "/contracts/ETHUSDT/oi/" + str(period["end_ms"])
        assert client.get(url).json()["period"] == period
    assert all(p["receipt_verified"] and p["owner_bytes_and_values_match"] for p in doc["periods"])
    with closing(readonly(one_slot.db_file(root))) as db:
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        assert db.execute("SELECT count(*) FROM contracts").fetchone()[0] == 20
        assert db.execute("SELECT underlying_multiplier FROM contracts WHERE symbol='1000PEPEUSDT'").fetchone()[0] is None
        assert db.execute("SELECT mode FROM pipeline_runs WHERE run_id=?", (plan.slot(FIRST).token,)).fetchone()[0] == "offline"
    with closing(readonly(b.ops_path(dep))) as ops:
        assert ops.execute("SELECT count(*) FROM instruments").fetchone()[0] == 2
    assert b.control(dep, plan.identity, plan.seal, "close", now=lambda: FIRST + 2000)["incident"] == "prior_restored"
    assert one_slot.incident(root).read_bytes() == before and one_slot.marker(root).exists()
    gates.verify_canary(root, plan)


@pytest.mark.parametrize("fault", ["bad_seal", "wrong_revision", "wrong_incident", "wrong_canary", "nonfuture",
                                   "no_marker", "bad_source", "occupied", "disk", "copy_failure", "wrong_registration"])
def test_preparation_fails_closed(site, tmp_path, monkeypatch, fault):
    dep, plan, peer = site
    dest = tmp_path / "tested-backup"
    seal = plan.seal
    at = FIRST - 1000
    if fault == "bad_seal":
        seal = "0" * 64
    elif fault in ("wrong_revision", "wrong_incident", "wrong_canary"):
        changes = {"wrong_revision": {"commit": "e"*40}, "wrong_incident": {"incident_sha256": "e"*64},
                   "wrong_canary": {"canary_token": "missing-canary"}}
        plan = replace(plan, **changes[fault])
        seal = plan.seal
    elif fault == "nonfuture":
        at = FIRST
    elif fault == "no_marker":
        one_slot.marker(dep.root).unlink()
    elif fault == "bad_source":
        with closing(readonly(one_slot.db_file(dep.root))) as core:
            path = core.execute("SELECT file_path FROM metadata_sources ORDER BY id LIMIT 1").fetchone()[0]
        (dep.root / path).write_bytes(b"{}")
    elif fault == "occupied":
        with b.j.connection(b.ops_path(dep), write=True) as db:
            db.execute("INSERT INTO active_local VALUES('older-owner',1)")
    elif fault == "disk":
        from collections import namedtuple
        monkeypatch.setattr(b.shutil, "disk_usage", lambda *_: namedtuple("Disk", "free")(1024))
    elif fault == "copy_failure":
        monkeypatch.setattr(b, "backup", lambda *_: (_ for _ in ()).throw(OSError("injected copy failure")))
    else:
        with sqlite3.connect(one_slot.db_file(dep.root)) as c:
            c.execute("UPDATE contracts SET price_tick='wrong' WHERE symbol='BTCUSDT'")
    with pytest.raises((ValueError, OSError)):
        b.prepare(dep, plan, seal, dest, now=lambda: at)
    with closing(readonly(one_slot.db_file(dep.root))) as core:
        assert core.execute("SELECT count(*) FROM contracts").fetchone()[0] == 2
    assert not peer.seen and access_breaker.read(one_slot.incident(dep.root))["suspended"]


def test_seals_and_finite_calendar(site, tmp_path):
    dep, plan, _ = site
    with pytest.raises(ValueError): replace(plan, slots=7)
    with pytest.raises(ValueError): replace(plan, slots=2)
    with pytest.raises(ValueError): replace(plan, first_ms=FIRST+1)
    with pytest.raises(ValueError): gates.Deployment(dep.root, "production")
    with pytest.raises(ValueError): gates.BoundTransport(lambda *_: None, None, plan.slot(FIRST))
    assert checked_root(dep.root, "binding-rehearsal") == dep.root
    recurring = replace(plan, slots=6, prior_window="single-window")
    with pytest.raises((ValueError, sqlite3.OperationalError)):
        b.prepare(dep, recurring, recurring.seal, tmp_path / "unexpected", now=lambda: FIRST-1)
    cfg = plistlib.loads(recurring.plist(dep.root))
    assert cfg["Label"].endswith(plan.identity) and not cfg["RunAtLoad"] and not cfg["KeepAlive"]
    assert len(cfg["StartCalendarInterval"]) == 6 and cfg["ProgramArguments"][-1] == recurring.seal
    assert len({recurring.slot(t).token for t in recurring.times}) == 6


def test_stale_wake_lock_contention_and_duplicate(site, tmp_path):
    dep, plan, peer = site
    arm(site, tmp_path/"backup")
    enable(site)
    assert run_slot(site, FIRST - 1)["state"] == "outside_window"
    with pipeline_lock(one_slot.db_file(dep.root)):
        assert run_slot(site)["state"] == "lock_busy"
    assert not peer.seen and run_slot(site)["new_dispatch"] is False
    assert b.status(dep, plan.identity, plan.seal)["schedule"][0]["state"] == "lock_busy"


def test_pause_between_admission_and_transport(site, tmp_path):
    dep, plan, peer = site
    arm(site, tmp_path/"backup")
    enable(site)
    def stop(phase, task, aid):
        if phase == "transport_handoff" and not peer.seen:
            b.control(dep, plan.identity, plan.seal, "pause")
    run_slot(site, hook=stop)
    summary = b.status(dep, plan.identity, plan.seal)
    assert not peer.seen and summary["physical_starts"] == 0
    assert summary["state"] == "paused"


@pytest.mark.parametrize("code", [401, 403, 418, 429, 451])
def test_restriction_stops_and_new_incident_survives(site, tmp_path, code):
    dep, plan, peer = site
    arm(site, tmp_path/"backup")
    enable(site)
    peer.fault = lambda *_: (code, {}, b"")
    run_slot(site)
    actual = one_slot.incident(dep.root).read_bytes()
    assert json.loads(actual)["http_status"] == code and len(peer.seen) == 1
    assert run_slot(site)["new_dispatch"] is False
    result = b.control(dep, plan.identity, plan.seal, "close")
    assert result["incident"] == "other_stop_preserved" and one_slot.incident(dep.root).read_bytes() == actual


def test_skipped_wakeup_registers_only_real_missing_sources(site, tmp_path):
    dep, plan, peer = site
    arm(site, tmp_path/"backup")
    enable(site)
    assert run_slot(site, FIRST + 135000)["state"] == "outside_window"
    report = b.reconcile(dep, plan.identity, plan.seal, now=lambda: FIRST+200000)
    assert report == {"targets_checked": 1000, "refetches": 0}
    with closing(readonly(one_slot.db_file(dep.root))) as c:
        sql = "SELECT count(*), count(raw_file_id),count(detected_run_id) FROM observation_gaps WHERE symbol='ETHUSDT'"
        assert tuple(c.execute(sql).fetchone()) == (50, 0, 0)
    assert b.reconcile(dep, plan.identity, plan.seal, now=lambda: FIRST+210000) == report
    assert not peer.seen


def test_interruption_after_claim_requires_review(site, tmp_path):
    dep, plan, peer = site
    arm(site, tmp_path/"backup")
    enable(site)
    def crash(phase, task, aid):
        if phase == "manifest_claimed":
            raise KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        run_slot(site, hook=crash)
    assert run_slot(site) == {"state": "claimed", "new_dispatch": False}
    state = b.status(dep, plan.identity, plan.seal)["schedule"][0]
    assert state["overdue_claim"] and not peer.seen
    assert b.control(dep, plan.identity, plan.seal, "close")["state"] == "closed"


@pytest.mark.parametrize("fault", ["before_write", "before_ack"])
def test_local_repair_is_bounded_and_immutable(site, tmp_path, fault):
    dep, plan, peer = site
    arm(site, tmp_path/"backup")
    enable(site)
    def inject(phase, task, aid):
        if phase == fault and task and (task.symbol, task.dataset) == ("ETHUSDT", "oi"):
            raise OSError("injected local boundary")
    result = run_slot(site, hook=inject)
    assert result["state"] in ("incomplete", "unresolved")
    slot = plan.slot(FIRST)
    with b.j.connection(b.ops_path(dep)) as c:
        attempt = c.execute("SELECT a.id FROM attempts a JOIN tasks t ON t.id=a.task WHERE t.op=? "
                            "AND t.symbol='ETHUSDT' AND t.ds='oi'", (slot.token,)).fetchone()[0]
    old = b.publish(dep.root, slot)
    before = publication(dep.root, old)
    starts = len(peer.seen)
    fixed = b.local_repair(dep, plan.identity, plan.seal, slot.token, attempt)
    assert fixed["refetches"] == 0 and len(peer.seen) == starts
    assert publication(dep.root, fixed["publication"])["counts"]["stored_repaired"] == 25
    assert publication(dep.root, old) == before


def test_concurrent_two_ticks_and_spent_window(site, tmp_path):
    dep, plan, peer = site
    arm(site, tmp_path/"backup")
    enable(site)
    entered, release = threading.Event(), threading.Event()
    def hold(phase, task, aid):
        if phase == "manifest_claimed":
            entered.set()
            assert release.wait(4)
    result = []
    worker = threading.Thread(target=lambda: result.append(run_slot(site, hook=hold)))
    worker.start()
    try:
        assert entered.wait(4)
        assert run_slot(site) == {"state": "claimed", "new_dispatch": False}
    finally:
        release.set()
        worker.join(12)
    assert result[0]["state"] == "finished" and len(peer.seen) == 41


def test_prior_proof_then_six_slot_budget_pause_resume(site, tmp_path):
    dep, single, peer = site
    arm(site, tmp_path/"single-copy")
    enable(site)
    assert run_slot(site)["state"] == "finished"
    b.control(dep, single.identity, single.seal, "close", now=lambda: FIRST + 10000)
    trial = window(dep.root, "temporary-trial", FIRST + STEP, 6, single.identity)
    session = (dep, trial, peer)
    assert arm(session, tmp_path/"trial-copy")["registered"] == []
    enable(session)
    baseline = len(peer.seen)
    for i, at in enumerate(trial.times):
        change_peer(peer, trial, at)
        if i == 1:
            b.control(dep, trial.identity, trial.seal, "pause")
            assert run_slot(session, at)["state"] == "paused"
            b.control(dep, trial.identity, trial.seal, "enable", now=lambda: at+100)
            assert run_slot(session, at)["state"] == "paused_skip"
        else:
            assert run_slot(session, at)["state"] == "finished"
    assert len(peer.seen) - baseline == 200
    assert run_slot(session, trial.times[-1] + STEP)["state"] == "outside_window"
    b.control(dep, trial.identity, trial.seal, "close", now=lambda: trial.times[-1]+10000)
    assert not run_slot(session)["new_dispatch"]


def test_bad_backup_blocks_enable_and_close_survives_dirty_revision(site, tmp_path, monkeypatch):
    dep, plan, peer = site
    arm(site, tmp_path/"backup")
    fixture_clear(dep.root)
    (tmp_path/"backup"/"market_data.sqlite3").write_bytes(b"changed backup")
    with pytest.raises(ValueError, match="backup"):
        b.control(dep, plan.identity, plan.seal, "enable", now=lambda: FIRST)
    monkeypatch.setattr(m, "source_identity", lambda: ("f"*40, "a"*40))
    assert b.control(dep, plan.identity, plan.seal, "close")["state"] == "closed"
    assert b.status(dep, plan.identity, plan.seal)["state"] == "closed" and not peer.seen


def test_actual_calendar_readback_and_unknown_job_fail_closed(monkeypatch):
    from types import SimpleNamespace
    cases = []
    def machine(cmd, **kwargs):
        action = cmd[1]
        if action == "print-disabled":
            return SimpleNamespace(stdout='"com.crypto-pipeline.collector" => enabled\n"com.crypto-pipeline.catchup" => disabled')
        return SimpleNamespace(returncode=113, stderr="Could not find service", stdout="")
    monkeypatch.setattr(gates.subprocess, "run", machine)
    assert len(gates.legacy_jobs()) == 2
    def unknown(cmd, **kwargs):
        if cmd[1] == "print":
            return SimpleNamespace(returncode=1, stderr="permission denied", stdout="")
        return machine(cmd, **kwargs)
    monkeypatch.setattr(gates.subprocess, "run", unknown)
    with pytest.raises(ValueError, match="status unavailable"):
        gates.legacy_jobs()


def test_never_enabled_has_no_monitoring_outcomes(site, tmp_path):
    dep, plan, peer = site
    arm(site, tmp_path/"copy")
    b.control(dep, plan.identity, plan.seal, "pause")
    assert run_slot(site)["state"] == "paused"
    assert b.reconcile(dep, plan.identity, plan.seal, now=lambda: FIRST+STEP)["targets_checked"] == 0
    b.control(dep, plan.identity, plan.seal, "close", now=lambda: FIRST+STEP)
    assert b.status(dep, plan.identity, plan.seal)["schedule"][0]["state"] == "cancelled"
    assert not peer.seen


def test_existing_writer_excludes_preparation(site, tmp_path):
    from types import SimpleNamespace
    from crypto_pipeline.parallel.writer import writer_lock
    dep, _, peer = site
    with writer_lock(SimpleNamespace(ops=b.ops_path(dep))), pytest.raises(BlockingIOError):
        arm(site, tmp_path/"copy")
    assert not (tmp_path/"copy").exists() and not peer.seen


def test_unattributed_new_suspension_is_preserved(site, tmp_path):
    dep, plan, _ = site
    arm(site, tmp_path/"copy")
    path = one_slot.incident(dep.root)
    access_breaker.save(dict(version=1, suspended=True, first_detected_at="observed"), path)
    before = path.read_bytes()
    with pytest.raises(ValueError, match="Unattributed suspension"):
        b.control(dep, plan.identity, plan.seal, "close")
    assert before == path.read_bytes() and b.status(dep, plan.identity, plan.seal)["state"] == "closing"


def test_new_scheduler_adapter_checks_both_labels_and_seal(site, tmp_path, monkeypatch):
    from types import SimpleNamespace
    from binding_jobs import BoundJobs, MacJobs, ReviewRequired
    dep, plan, _ = site
    arm(site, tmp_path/"copy")
    base = {"grant":"absent", "temporary_loaded":False}
    monkeypatch.setattr(MacJobs, "observe", lambda _: dict(base))
    calls=[]
    def fake_ctl(*args):
        calls.append(args[-1])
        return SimpleNamespace(returncode=113, stderr=f'Could not find service "com.crypto-pipeline.bound.{plan.identity}"')
    jobs=BoundJobs(dep.root, tmp_path, plan.identity, {}, fake_ctl, seal=plan.seal)
    assert jobs.observe()["grant"] == "open" and calls[-1].endswith(".bound."+plan.identity)
    jobs.seal="invalid"
    with pytest.raises(ReviewRequired, match="differs"): jobs.observe()
    jobs.seal=plan.seal
    b.control(dep, plan.identity, plan.seal, "close")
    assert jobs.observe()["grant"]=="sealed"
    base["grant"]="unknown"
    with pytest.raises(ReviewRequired, match="legacy canary"): jobs.observe()


def test_metadata_budget_shared_by_all_scheduled_wakes(site, tmp_path, monkeypatch):
    from crypto_pipeline.parallel import engine
    dep, single, peer = site
    arm(site, tmp_path/"one")
    enable(site)
    assert run_slot(site)["state"] == "finished"
    b.control(dep, single.identity, single.seal, "close", now=lambda: FIRST+1500)
    trial = window(dep.root, "cache-cap", FIRST+STEP, 2, single.identity)
    phase = (dep, trial, peer)
    arm(phase, tmp_path/"two")
    enable(phase)
    monkeypatch.setattr(engine, "cached_metadata", lambda *a, **kw: None)
    change_peer(peer, trial, trial.times[0])
    first = run_slot(phase)
    assert first["state"] == "finished" and first["physical_starts"] == 41
    prior = len(peer.seen)
    change_peer(peer, trial, trial.times[1])
    result = run_slot(phase, trial.times[1])
    assert result["state"] in ("incomplete","unresolved")
    assert len(peer.seen) == prior
    assert b.status(dep, trial.identity, trial.seal)["physical_starts"] == 41


def test_backups_restore_to_separate_databases(site, tmp_path):
    dep, plan, _ = site
    backup_path = tmp_path/"backup"
    saved = arm(site, backup_path)["backup"]
    restored = tmp_path/"separate-restoration"
    restored.mkdir()
    for name in ("market_data.sqlite3","one-slot.sqlite3","dispatch.sqlite3"):
        assert file_hash(backup_path/name) == saved["files"][name]
        with closing(readonly(backup_path/name)) as src, closing(sqlite3.connect(restored/name)) as dst:
            src.backup(dst)
            assert dst.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
            assert dst.execute("PRAGMA foreign_key_check").fetchall() == []
        assert one_slot.logical_digest(restored/name) == one_slot.logical_digest(backup_path/name)
    with closing(readonly(restored/"market_data.sqlite3")) as before, closing(readonly(one_slot.db_file(dep.root))) as after:
        assert before.execute("SELECT count(*) FROM contracts").fetchone()[0] == 2
        assert after.execute("SELECT count(*) FROM contracts").fetchone()[0] == 20


def test_pause_wins_during_backup_revalidation(site, tmp_path, monkeypatch):
    dep, plan, peer = site
    arm(site, tmp_path/"backup")
    fixture_clear(dep.root)
    check = b.verify_safeguards
    def interrupt(*args, **kwargs):
        check(*args, **kwargs)
        b.control(dep, plan.identity, plan.seal, "pause")
    monkeypatch.setattr(b, "verify_safeguards", interrupt)
    with pytest.raises(ValueError, match="newer pause"):
        b.control(dep, plan.identity, plan.seal, "enable", now=lambda: FIRST-100)
    assert b.status(dep, plan.identity, plan.seal)["state"] == "paused"
    assert run_slot(site)["new_dispatch"] is False and not peer.seen


def test_bound_whole_volume_noise_and_owned_budget_are_independent(site, tmp_path, monkeypatch):
    from crypto_pipeline.parallel import storage_budget
    dep, plan, peer = site
    arm(site, tmp_path / "backup")
    enable(site)
    baseline = storage_budget.Budget.open(dep.root, "window-"+plan.identity, b.RESERVE, b.GROWTH).header
    original = storage_budget.shutil.disk_usage
    monkeypatch.setattr(storage_budget.shutil, "disk_usage",
                        lambda path: original(path)._replace(free=baseline["volume_start"]-70*1024**2))
    result = run_slot(site)
    assert result["consumer_ready"] == 1000 and len(peer.seen) == 41
    sample = result["storage"]
    assert sample["volume_signal"] == "unattributed_shared_volume_movement"
    assert sample["high_water"] < b.GROWTH


def test_bound_true_owned_extension_pauses_before_any_page(site, tmp_path):
    dep, plan, peer = site
    arm(site, tmp_path / "backup")
    enable(site)
    log = dep.root / "logs" / ("window-"+plan.identity+".log")
    log.parent.mkdir(exist_ok=True)
    with log.open("xb") as out:
        out.truncate(b.GROWTH)
    result = run_slot(site)
    assert result["storage"]["reason"] == "owned_budget_overrun"
    assert result["state"] == "unresolved" and not peer.seen
    assert run_slot(site)["new_dispatch"] is False


def test_bound_malformed_btc_is_last_physical_page(site, tmp_path):
    dep, plan, peer = site
    arm(site, tmp_path / "backup")
    enable(site)
    peer.fault = lambda symbol, ds, body: (200, {}, b"{" if (symbol, ds) == ("BTCUSDT", "oi") else body)
    result = run_slot(site)
    assert result["state"] != "finished"
    paths = [(peer.responses[path][1], peer.responses[path][2]) for path in peer.seen]
    assert paths[-1] == ("BTCUSDT", "oi") and paths.count(("BTCUSDT", "oi")) == 1
    before = len(paths)
    assert not run_slot(site)["new_dispatch"] and len(peer.seen) == before


def test_predecessor_missing_canonical_owner_is_rejected(site):
    dep, plan, _ = site
    with closing(readonly(one_slot.ledger(dep.root))) as ledger:
        at = ledger.execute("SELECT t FROM slot WHERE token=?", (plan.canary_token,)).fetchone()[0]
    target = next(task for task in one_slot.targets(at) if task.symbol == "BTCUSDT" and task.dataset == "oi")
    with closing(sqlite3.connect(one_slot.db_file(dep.root))) as db:
        removed = db.execute("DELETE FROM oi_observations WHERE symbol=? AND bucket_end_ms=?",
                             (target.symbol, target.targets[0])).rowcount
        assert removed == 1
        db.commit()
    with pytest.raises(ValueError, match="Canonical row, values or original owner"):
        gates.verify_canary(dep.root, plan)
