"""Sealed, finite scheduling and catalog enrollment for a supervised manifest window."""

from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import plistlib
import re
import shutil
import sqlite3
import sys

from ..storage.metadata import register_specifications
from . import journal
from .manifest import MANIFEST_SHA256, STEP, Roster, Slot, digest, packed
from .manifest_readback import readonly
from .manifest_slot import registered
from .one_slot import PRODUCTION, check_backup, db_file, incident, ledger, logical_digest, marker

CANARY = "f0912e337c3a9d59f34f1d5eb9e00e9391b0b341"  # Reference revision for rehearsal only.
# The reviewed installation supplies these two independent pins for live enrollment.
METADATA_ID: int | None = None
METADATA_HASH: str | None = None
RESERVE = 4 * 1024**3
GROWTH = 64 * 1024**2

SCHEMA = """
CREATE TABLE IF NOT EXISTS bound_windows(
 id TEXT PRIMARY KEY,seal TEXT UNIQUE NOT NULL,plan TEXT NOT NULL,root TEXT NOT NULL,
 prior BLOB NOT NULL,backup TEXT NOT NULL,free_bytes INTEGER NOT NULL,state TEXT NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS one_bound_window ON bound_windows((1)) WHERE state!='closed';
CREATE TABLE IF NOT EXISTS bound_schedule(
 window_id TEXT NOT NULL REFERENCES bound_windows(id),token TEXT PRIMARY KEY,
 slot_ms INTEGER NOT NULL UNIQUE,state TEXT NOT NULL,observed_ms INTEGER,ended_ms INTEGER,
 detail TEXT,publication TEXT);
"""


@dataclass(frozen=True)
class BoundSlot(Slot):
    window_id: str
    window_seal: str
    environment: str

    @property
    def document(self):
        return dict(super().document, window=self.window_id, window_seal=self.window_seal,
                    environment=self.environment)


@dataclass(frozen=True)
class Window:
    identity: str
    first_ms: int
    slots: int
    commit: str
    tree: str
    environment: str
    canary_token: str
    incident_sha256: str
    approval_ref: str
    eligibility_ref: str
    prior_window: str | None = None

    def __post_init__(self):
        if not re.fullmatch(r"[a-z0-9-]{3,24}", self.identity):
            raise ValueError("Expected a short lowercase window ID")
        if type(self.slots) is not int or not 1 <= self.slots <= 6:
            raise ValueError("Approve between one and six five-minute slots")
        if self.environment not in ("production", "binding-rehearsal"):
            raise ValueError("Unknown window environment")
        if not re.fullmatch("[0-9a-f]{64}", self.incident_sha256):
            raise ValueError("Expected the reviewed incident digest")
        if not re.fullmatch("[A-Za-z0-9-]{8,72}", self.canary_token):
            raise ValueError("Expected the distinct, completed Engine V2 canary token")
        if any(not isinstance(ref, str) or not ref.strip() or len(ref) > 240
               for ref in (self.approval_ref, self.eligibility_ref)):
            raise ValueError("Expected operator and exact-use evidence references")
        if self.slots > 1 and not self.prior_window:
            raise ValueError("A recurring trial needs a successful previously closed single slot")
        for target in self.times:
            self.base_slot(target)  # Validate revision, alignment, roster and contract lifetime.

    @property
    def times(self):
        return tuple(self.first_ms + i * STEP for i in range(self.slots))

    def base_slot(self, at):
        return Slot(f"manifest-v1-bound-{self.identity}-{at}", at, self.commit, self.tree, Roster.reviewed(20))

    @property
    def document(self):
        return dict(version="production-window/1", parameters=asdict(self), manifest=MANIFEST_SHA256,
                    slots=[self.base_slot(at).document for at in self.times],
                    max_gets=40 * self.slots + 1, max_metadata=1,
                    max_entity_bytes=40 * self.slots * 196608 + 2097152,
                    growth_bytes=GROWTH, free_reserve_bytes=RESERVE, prechecks=0)

    @property
    def seal(self):
        return digest(self.document)

    def slot(self, at):
        if at not in self.times:
            raise ValueError("UTC slot outside sealed window")
        base = self.base_slot(at)
        return BoundSlot(base.token, at, self.commit, self.tree, base.roster,
                         self.identity, self.seal, self.environment)

    def plist(self, root):
        dates = []
        for ms in self.times:
            local = datetime.fromtimestamp(ms / 1000).astimezone()
            dates.append(dict(Month=local.month, Day=local.day, Hour=local.hour, Minute=local.minute))
        return plistlib.dumps(dict(Label="com.crypto-pipeline.bound." + self.identity,
            RunAtLoad=False, KeepAlive=False, StartCalendarInterval=dates,
            ProgramArguments=[sys.executable, "-B", "-m", "crypto_pipeline.parallel.binding_cli",
                              "tick", self.identity, "--seal", self.seal],
            WorkingDirectory=str(root), EnvironmentVariables={
                "PYTHONPATH": str(Path(__file__).resolve().parents[2]), "PYTHONDONTWRITEBYTECODE": "1",
                "CRYPTO_PIPELINE_ROOT": str(root)}))


def file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checked_root(root, environment):
    if environment == "production" and PRODUCTION is None:
        raise ValueError("Production binding requires its fixed production root")
    root = Path(root)
    if root != root.resolve(strict=True):
        raise ValueError("Use the exact root without filesystem aliases")
    if environment == "production":
        if root != PRODUCTION or os.environ.get("ENGINE_LAB_GUARDED") == "1":
            raise ValueError("Production binding requires its fixed production root")
    elif environment == "binding-rehearsal":
        outer = Path(os.environ.get("ENGINE_LAB_ROOT", "/nonexistent")).resolve()
        if (os.environ.get("ENGINE_LAB_GUARDED") != "1" or not (outer / ".engine-lab").is_file()
                or not root.is_relative_to(outer) or root == outer or root == PRODUCTION):
            raise ValueError("Binding rehearsal requires a guarded private child directory")
    else:
        raise ValueError("Unknown environment")
    return checked_installation_paths(root)


def checked_installation_paths(root):
    """Validate file identities after the caller has established the installation root."""
    for name in ("data/db/market_data.sqlite3", "data/state", "data/raw", "logs",
                 "data/raw/v2", "data/state/dispatch.sqlite3", "data/state/one-slot.sqlite3",
                 "data/state/binance-access.json", "data/state/operator-paused"):
        path = root / name
        if path.resolve() != path:
            raise ValueError("Unexpected path alias: " + name)
    if not db_file(root).is_file() or not (root / "data/raw").is_dir():
        raise ValueError("Missing canonical database or raw source directory")
    return root


def enrollment(db, root, first):
    """Register only absent native contracts from the exact indexed historical source."""
    source_id, expected_hash = METADATA_ID, METADATA_HASH
    if first.environment == "binding-rehearsal":
        # Deterministic projection of the reviewed roster. Never selects the newest local source.
        from .manifest import Roster
        native = [json.loads(m.specification_json) for m in Roster.reviewed(20).entries]
        expected_hash = hashlib.sha256(packed({"symbols": native}).encode()).hexdigest()
        found = db.execute("SELECT id FROM metadata_sources WHERE sha256=? ORDER BY id LIMIT 1",
                           (expected_hash,)).fetchone()
        source_id = found[0] if found else None
    if source_id is None or expected_hash is None:
        raise ValueError("Reviewed enrollment metadata source is missing")
    row = db.execute("SELECT file_path,sha256,retrieved_at_ms,payload_json FROM metadata_sources "
                     "WHERE id=?", (source_id,)).fetchone()
    if not row or row[1] != expected_hash:
        raise ValueError("Reviewed enrollment metadata source is missing")
    path = (root / row[0]).resolve(strict=True)
    if not path.is_relative_to(root / "data/raw") or file_hash(path) != expected_hash:
        raise ValueError("Enrollment metadata file differs from its indexed source")
    payload = row[3].encode()
    if hashlib.sha256(payload).hexdigest() != expected_hash:
        raise ValueError("Enrollment metadata payload differs")
    records = json.loads(payload)["symbols"]
    first.roster.validate_metadata(records)
    by_symbol = {r["symbol"]: r for r in records}
    new = {}
    for member in first.roster.entries:
        if not db.execute("SELECT 1 FROM contracts WHERE symbol=?", (member.symbol,)).fetchone():
            new[member.symbol] = by_symbol[member.symbol]
            for dataset in ("oi", "klines"):
                db.execute("INSERT INTO monitoring_windows VALUES(?,?,?,'5m',?,NULL,NULL)",
                           (first.roster.venue, member.symbol, dataset, first.ends(dataset)[0]))
    register_specifications(db, new, source_id, row[2])
    registered(db, first)
    return sorted(new)


def backup(root, destination, job_definitions):
    """Called under the stable collector lock. Preserve canonical, operational and stop evidence."""
    dest = Path(destination)
    if (dest != dest.resolve() or dest.is_relative_to(root) or dest.exists()
            or not dest.parent.is_dir()):
        raise ValueError("Backup must be a new private directory outside the data root")
    if shutil.disk_usage(dest.parent).free < db_file(root).stat().st_size + RESERVE + GROWTH:
        raise ValueError("Insufficient space for backup and reserve")
    dest.mkdir(mode=0o700)
    items = {}
    for src in (db_file(root), ledger(root), root / "data/state/dispatch.sqlite3"):
        if not src.exists():
            continue
        dst = dest / src.name
        with closing(readonly(src)) as source, closing(sqlite3.connect(dst)) as copy:
            source.backup(copy)
            if copy.execute("PRAGMA integrity_check").fetchall() != [("ok",)] or copy.execute("PRAGMA foreign_key_check").fetchone():
                raise ValueError("Backup integrity failed: " + src.name)
        if logical_digest(src) != logical_digest(dst):
            raise ValueError("Backup differs from paused source: " + src.name)
        items[src.name] = file_hash(dst)
    check_backup(dest / db_file(root).name, root)
    for src in (incident(root), marker(root), *job_definitions):
        dst = dest / src.name
        shutil.copyfile(src, dst)
        items[src.name] = file_hash(dst)
    receipt = dest / "SHA256.json"
    receipt.write_text(packed(items))
    for path in dest.iterdir():
        path.chmod(0o600)
        with path.open("rb") as f:
            os.fsync(f.fileno())
    journal.fsync_dir(dest)
    journal.fsync_dir(dest.parent)
    if shutil.disk_usage(root).free < RESERVE + GROWTH:
        raise ValueError("Post-backup reserve failed")
    return dict(path=str(dest), files=items, manifest_sha256=file_hash(receipt))
