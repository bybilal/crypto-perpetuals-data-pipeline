"""Synthetic input adapter for supervised-window tests. All operations are scratch-only."""

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3

from crypto_pipeline import access_breaker
from crypto_pipeline.parallel import manifest_slot, one_slot
from crypto_pipeline.parallel.bound_window import CANARY, Window, file_hash
from crypto_pipeline.parallel.manifest import Roster, Slot, STEP
from manifest_rehearsal import Replay, T, encoded, seed, server

LEGACY = "predecessor-fixture"
FIRST = T + STEP
TEST_PINS = ("a" * 40, "b" * 40)


def fixture_clear(root):
    """Construct a simulated clearance on the local test incident only."""
    if not root.resolve().is_relative_to(Path(os.environ["ENGINE_LAB_ROOT"]).resolve()):
        raise ValueError("Expected a disposable root")
    path = one_slot.incident(root)
    access_breaker.save(dict(access_breaker.read(path), suspended=False, cleared_at="fixture",
                             cleared_run_id="fixture-clearance"), path)


def predecessor(root, pins=TEST_PINS):
    seed_plan = Slot("manifest-v1-seed-fixture", T, *pins, Roster.reviewed(2))
    peer = Replay(seed_plan)
    seed(root, seed_plan, peer.metadata, warm=True)
    # Two legacy instruments have a newer receipt. The incoming 18 still use the
    # archived roster, so the first fleet collection must refresh shared metadata.
    from crypto_pipeline.storage.metadata import load_metadata
    from crypto_pipeline.parallel.model import utc_ms
    raw = root / "data/raw"
    recent = raw / "fixture-two-contract-refresh.json"
    recent.write_bytes(encoded({"symbols": [json.loads(m.specification_json)
                                           for m in seed_plan.roster.entries]}))
    with closing(sqlite3.connect(one_slot.db_file(root))) as db, db:
        load_metadata(db, raw, root, paths=[recent],
                      symbols=tuple(m.symbol for m in seed_plan.roster.entries),
                      retrieved_ms=utc_ms())
    one_slot.marker(root).touch()
    access_breaker.save(dict(version=1, suspended=True, reason="local simulated restriction", http_status=451,
                             first_detected_at="fixture", first_run_id="fixture-prior"), one_slot.incident(root))
    db = one_slot.db_file(root)
    bk = root.parent / (root.name + "-canary-copy.sqlite3")
    with closing(sqlite3.connect(db)) as original, closing(sqlite3.connect(bk)) as copy:
        original.backup(copy)
    one_slot.arm(root, LEGACY, T, CANARY, bk, environment="lab", now=lambda: T - 80000)
    check_path = "/futures/data/openInterestHist?symbol=BTCUSDT&period=5m&limit=1"
    check_member = json.loads(peer.responses[seed_plan.route(seed_plan.tasks[1])][0])[-1]
    peer.responses[check_path] = (encoded([dict(check_member, timestamp=T - 60000)]), "BTCUSDT", "oi")
    with server(peer) as port:
        check = one_slot.precheck(root, LEGACY, CANARY, environment="lab", loopback=port, now=lambda: T - 1000)
        assert check["status"] == "passed", check
        fixture_clear(root)
        result = one_slot.dispatch(root, LEGACY, CANARY, environment="lab", loopback=port, now=lambda: T)
        assert result["outcome"] == "success", result
        one_slot.restore(root, LEGACY)
    assert len(peer.seen) == 5
    return file_hash(one_slot.incident(root))


def window(root, identity="single-window", first=FIRST, slots=1, prior=None, pins=TEST_PINS):
    return Window(identity, first, slots, *pins, "binding-rehearsal", LEGACY,
                  file_hash(one_slot.incident(root)), "fixture-operator-decision", "fixture-exact-use", prior)


def peer_for(plan, at):
    return Replay(plan.slot(at))


def change_peer(peer, plan, at):
    other = peer_for(plan, at)
    peer.responses.update(other.responses)
