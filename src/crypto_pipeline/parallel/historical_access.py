"""Read an operator-provisioned grant for a single historical batch. No control changes here."""
from contextlib import closing
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import plistlib
import stat

from .binding_gates import assert_canary_closed, clearance, legacy_jobs, saved_restriction
from .. import access_breaker
from .manifest_readback import readonly
from .manifest_slot import source_identity
from .model import utc_ms
from .writer import strict_json


def file_hash(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


@dataclass(frozen=True)
class Authority:
    path: Path
    checksum: str

    def document(self):
        mode = self.path.lstat()
        if (not stat.S_ISREG(mode.st_mode) or mode.st_uid != os.getuid() or mode.st_mode & 0o077
                or mode.st_size > 8192 or self.path.resolve() != self.path):
            raise ValueError("Use an owner-only regular approval file")
        body = self.path.read_bytes()
        if hashlib.sha256(body).hexdigest() != self.checksum:
            raise ValueError("Approval bytes changed")
        return strict_json(body)

    def installed_root(self):
        document = self.document()
        roots = {Path(plistlib.loads(p.read_bytes())["WorkingDirectory"]) for p in legacy_jobs()}
        if roots != {Path(document["root"])}:
            raise ValueError("Installed job roots differ from approval")
        return roots.pop()

    def check_access(self, root, plan):
        doc = self.document()
        if (doc["seal"] != plan.seal or doc["token"] != plan.token or doc["root"] != str(root)
                or doc["scope"] != "one supervised historical batch" or not doc["operator_approval"]
                or not doc["access_decision"] or len(plan.pages) > 8):
            raise ValueError("A matching separately approved single batch is required")
        prior = Path(doc["backup"]) / "data/state/binance-access.json"
        if file_hash(prior) != doc["incident_sha256"]:
            raise ValueError("Restoration incident differs from grant")
        if not saved_restriction(prior):
            raise ValueError("Reviewed prior restriction is missing")
        clearance(root, prior.read_bytes())
        if (not doc.get("clearance_run_id") or
                access_breaker.read(root / "data/state/binance-access.json").get("cleared_run_id") != doc["clearance_run_id"]):
            raise ValueError("Explicit clearance belongs to another grant")

    def verify(self, root, plan):
        doc = self.document()
        if self.installed_root() != root or source_identity() != (doc["commit"], doc["tree"]):
            raise ValueError("Production identity differs from approved runtime")
        self.check_access(root, plan)
        backup = Path(doc["backup"]).resolve(strict=True)
        if backup.is_relative_to(root) or file_hash(backup / "CHECKPOINT.json") != doc["backup_sha256"]:
            raise ValueError("A verified external checkpoint is required")
        baseline = json.loads((backup / "CHECKPOINT.json").read_bytes())
        planning = Path(doc["planning_checkpoint"]).resolve(strict=True)
        if (planning.is_relative_to(root) or file_hash(planning / "CHECKPOINT.json") != plan.source
                or plan.source != doc["planning_checkpoint_sha256"]):
            raise ValueError("Planning checkpoint differs from grant")
        if set(baseline["sqlite"]) != {"canonical", "dispatch", "canary"}:
            raise ValueError("Incomplete database checkpoint")
        for entry in baseline["sqlite"].values():
            path = (backup / entry["relative_path"]).resolve(strict=True)
            if (not path.is_relative_to(backup) or file_hash(path) != entry["sha256"]
                    or entry["integrity"] != "ok" or entry["fk_violations"] != 0):
                raise ValueError("Backup verification failed")
        if file_hash(backup / "SOURCE_INVENTORY.json") != baseline["source_inventory_sha256"]:
            raise ValueError("Source inventory digest differs")
        for item in json.loads((backup / "SOURCE_INVENTORY.json").read_bytes()):
            if item["input_family"]:
                continue  # The three closed backup images were checked above.
            path = (backup / item["path"]).resolve(strict=True)
            if not path.is_relative_to(backup) or file_hash(path) != item["sha256"]:
                raise ValueError("Backup source or control digest differs")
        from datetime import datetime
        backup_ms = int(datetime.fromisoformat(baseline["captured_utc"]).timestamp() * 1000)
        if not max(plan.as_of,plan.opens-1800000) <= backup_ms <= min(utc_ms(),plan.expires):
            raise ValueError("Backup predates the planning checkpoint or postdates the grant")
        with closing(readonly(root / "data/db/market_data.sqlite3")) as canonical:
            if (canonical.execute("PRAGMA user_version").fetchone()[0] != 4 or
                    canonical.execute("SELECT max(version) FROM collection_schema_version").fetchone()[0] != 2 or
                    not canonical.execute("SELECT 1 FROM sqlite_schema WHERE name='v2_capture_commits'").fetchone()):
                raise ValueError("Expected existing canonical v4 and lifecycle v2")
        assert_canary_closed(root)
        with closing(readonly(root / "data/state/dispatch.sqlite3")) as db:
            proof = db.execute("SELECT document FROM manifest_publications WHERE revision=?", (doc["fleet_publication"],)).fetchone()
            if not proof or hashlib.sha256(proof[0].encode()).hexdigest() != doc["fleet_publication"]:
                raise ValueError("Fleet publication differs from the approved predecessor")
            fleet = json.loads(proof[0])
            if (fleet["environment"] != "production" or fleet["commit"] != doc["fleet_live_commit"]
                    or fleet["consumer_ready_count"] != 1000 or not fleet["full_coverage"]):
                raise ValueError("Expected the complete original 20-contract fleet proof")
            if (db.execute("SELECT 1 FROM bound_windows WHERE state!='closed'").fetchone()
                    or db.execute("SELECT 1 FROM manifest_slots WHERE state IN ('claimed','prepared','unresolved')").fetchone()
                    or db.execute("SELECT 1 FROM active_local").fetchone()
                    or db.execute("SELECT 1 FROM operations WHERE status IN ('running','pending_review') "
                                  "AND id NOT IN (SELECT op FROM tasks WHERE op GLOB ?)", (plan.token + "-p[0-9]*",)).fetchone()):
                raise ValueError("Another operational grant requires attention")
