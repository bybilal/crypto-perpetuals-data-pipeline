"""Production proof intake is local, read-only, and specific to one restored grant."""

import hashlib
import json

import pytest

from crypto_pipeline.parallel import completed_canary as proof


@pytest.fixture
def closed(tmp_path, monkeypatch):
    # Synthetic file bodies stay in the test directory. Only their test digests are trusted here.
    monkeypatch.setattr(proof, "TOKEN", "synthetic-canary-proof")
    monkeypatch.setattr(proof, "SLOT_MS", 1_800_000_060_000)
    monkeypatch.setattr(proof, "REVISION", "1" * 40)
    monkeypatch.setattr(proof, "TREE", "2" * 40)
    op = tmp_path / proof.TOKEN
    op.mkdir()
    plan = {"backup": str(op / "backups/before.sqlite3"), "revision": proof.REVISION,
            "token": proof.TOKEN, "t": proof.SLOT_MS}
    row = {"token": proof.TOKEN, "t": proof.SLOT_MS, "state": "success", "restored": 9, "start": 5,
           "finish": 8, "result": json.dumps({"workers_drained": True})}
    check = {"state": "passed", "result": '{"physical_starts": 1}'}
    files = {
        "packet-preflight.json": {"code": [{"commit": proof.REVISION, "tree": proof.TREE, "clean": True}]},
        "restored.out": {"restored_ms": 9, "jobs": {"grant": "sealed"}},
        "verify_100.out": {"result": "PASS", "origin": "production", "token": proof.TOKEN, "slot_ms": proof.SLOT_MS,
                           "revision": proof.REVISION, "memberships": 100, "restored_ms": 9,
                           "pages": [{"route": "BTCUSDT/oi", "attempt": "example"}]},
        "wire_accounting.out": {"token": proof.TOKEN,
                                "grant": {"start": 5, "finish": 8, "result": json.loads(row["result"])},
                                "precheck": {"state": "passed", "receipt": json.loads(check["result"])},
                                "reservations": [{"route": "BTCUSDT/oi", "aid": "example"}]},
    }
    pins = {}
    for name, doc in files.items():
        body = json.dumps(doc).encode()
        (op / name).write_bytes(body)
        pins[name] = hashlib.sha256(body).hexdigest()
    meter = proof.receipt_path(tmp_path, proof.TOKEN)
    meter.parent.mkdir(parents=True)
    meter.write_bytes(b"test storage receipt")
    monkeypatch.setattr(proof, "RECEIPTS", pins)
    monkeypatch.setattr(proof, "METER", hashlib.sha256(meter.read_bytes()).hexdigest())
    return tmp_path, row, plan, check, {"BTCUSDT/oi": "example"}


def test_accept_bound_production_receipts(closed):
    assert proof.publication(*closed)["BTCUSDT/oi"]["attempt"] == "example"


@pytest.mark.parametrize("fault", [
    "wrong_token", "wrong_tree", "wrong_revision", "withheld", "unsealed", "other_directory",
    "failed_meter", "changed_verifier", "changed_restore", "wrong_attempt", "changed_precheck", "undrained",
])
def test_reject_invalid_production_proof(closed, monkeypatch, fault):
    root, row, plan, check, wires = closed
    if fault == "wrong_token":
        row["token"] = "another-canary"
    elif fault == "wrong_tree":
        monkeypatch.setattr(proof, "TREE", "a" * 40)
    elif fault == "wrong_revision":
        plan["revision"] = "b" * 40
    elif fault == "withheld":
        row["state"] = "withheld"
    elif fault == "unsealed":
        row["restored"] = None
    elif fault == "other_directory":
        plan["backup"] = str(root / "other/backups/file.sqlite3")
    elif fault == "failed_meter":
        proof.receipt_path(root, proof.TOKEN).write_bytes(b"failed storage check")
    elif fault in ("changed_verifier", "changed_restore"):
        name = "verify_100.out" if fault == "changed_verifier" else "restored.out"
        (root / proof.TOKEN / name).write_bytes(b"{}")
    elif fault == "wrong_attempt":
        wires["BTCUSDT/oi"] = "another"
    elif fault == "changed_precheck":
        check["result"] = '{"physical_starts": 2}'
    else:
        row["result"] = '{"workers_drained": false}'
    with pytest.raises(ValueError):
        proof.publication(*closed)
