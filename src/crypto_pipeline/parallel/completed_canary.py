"""Authenticate the single restored production canary accepted by the wider binding."""

import hashlib
import json
from pathlib import Path

from .storage_budget import receipt_path

# Production receipts and trust anchors are specific to the reviewed installation.
# The verifier remains available for checking independently pinned evidence.
TOKEN: str | None = None
SLOT_MS: int | None = None
REVISION: str | None = None
TREE: str | None = None
RECEIPTS: dict[str, str] = {}
METER: str | None = None


def pinned_bytes(path, expected):
    if path != path.resolve(strict=True) or not path.is_file():
        raise ValueError(f"Invalid canary proof file: {path.name}")
    with path.open("rb") as stream:
        content = stream.read(128 * 1024 + 1)
    if len(content) > 128 * 1024 or hashlib.sha256(content).hexdigest() != expected:
        raise ValueError(f"Canary proof digest differs: {path.name}")
    return content


def publication(root, row, plan, precheck, wires):
    """Join the sealed grant and requests to independent source, storage and restoration receipts."""
    expected_files = {"packet-preflight.json", "verify_100.out", "restored.out", "wire_accounting.out"}
    if not all((TOKEN, SLOT_MS, REVISION, TREE, METER)) or set(RECEIPTS) != expected_files:
        raise ValueError("No complete trusted production proof is configured")
    if (row["token"], row["t"], row["state"], plan["revision"]) != (TOKEN, SLOT_MS, "success", REVISION):
        raise ValueError("Unexpected production canary identity or disposition")
    if (plan["token"], plan["t"]) != (TOKEN, SLOT_MS):
        raise ValueError("Canary grant plan identity differs")
    backup = Path(plan["backup"])
    operation = backup.parent.parent
    if not backup.is_absolute() or backup.parent.name != "backups" or operation.name != TOKEN:
        raise ValueError("Unexpected private canary proof directory")

    evidence = {name: json.loads(pinned_bytes(operation / name, digest)) for name, digest in RECEIPTS.items()}
    pinned_bytes(receipt_path(root, TOKEN), METER)
    preflight = evidence["packet-preflight.json"]
    verified = evidence["verify_100.out"]
    restored = evidence["restored.out"]
    wire = evidence["wire_accounting.out"]

    if not any(c["commit"] == REVISION and c["tree"] == TREE and c["clean"] is True for c in preflight["code"]):
        raise ValueError("Canary runtime tree or revision differs")
    if (verified["result"], verified["origin"], verified["token"], verified["slot_ms"],
            verified["revision"], verified["memberships"]) != ("PASS", "production", TOKEN, SLOT_MS, REVISION, 100):
        raise ValueError("Unexpected verified production publication")
    if (not row["restored"] or row["restored"] != verified["restored_ms"]
            or row["restored"] != restored["restored_ms"] or restored["jobs"]["grant"] != "sealed"):
        raise ValueError("Canary restoration evidence differs")
    if (wire["token"] != TOKEN or json.loads(row["result"]) != wire["grant"]["result"]
            or (row["start"], row["finish"]) != (wire["grant"]["start"], wire["grant"]["finish"])
            or precheck["state"] != wire["precheck"]["state"]
            or json.loads(precheck["result"]) != wire["precheck"]["receipt"]
            or wires != {item["route"]: item["aid"] for item in wire["reservations"]}):
        raise ValueError("Canary grant or physical request accounting differs")
    return {page["route"]: page for page in verified["pages"]}
