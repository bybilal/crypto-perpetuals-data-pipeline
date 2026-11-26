"""Checked legacy collector transition for a bounded window. No automatic installation."""

import argparse
import json
from pathlib import Path

from contextlib import closing

from crypto_pipeline.parallel import manifest_slot, one_slot
from crypto_pipeline.parallel.bound_window import Window
from crypto_pipeline.parallel.manifest_readback import readonly
from ordinary_job_transition import MacJobs, job_state
from scheduler_sequence import ReviewRequired, transition


class BoundJobs(MacJobs):
    def __init__(self, *args, seal, **kwargs):
        super().__init__(*args, **kwargs)
        self.seal = seal

    def observe(self):
        observed = super().observe()
        loaded, _ = job_state(self.ctl, self.domain, "com.crypto-pipeline.bound." + self.token)
        observed["temporary_loaded"] |= loaded
        if observed["grant"] != "absent":
            raise ReviewRequired("A legacy canary exists under this identity or remains open")
        ops = self.root / "data/state/dispatch.sqlite3"
        if not ops.is_file():
            raise ReviewRequired("Missing predecessor operations ledger")
        with closing(readonly(ops)) as db:
            if db.execute("SELECT 1 FROM sqlite_schema WHERE name='bound_windows'").fetchone():
                if db.execute("SELECT 1 FROM bound_windows WHERE id!=? AND state!='closed'", (self.token,)).fetchone():
                    raise ReviewRequired("Another manifest window is open")
                row = db.execute("SELECT state,seal FROM bound_windows WHERE id=?", (self.token,)).fetchone()
                if row:
                    if row["seal"] != self.seal:
                        raise ReviewRequired("Stored manifest grant differs")
                    observed["grant"] = "sealed" if row["state"] == "closed" else "open"
        return observed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["unload", "restore"])
    parser.add_argument("--plan", required=True, type=Path)
    parser.add_argument("--seal", required=True)
    parser.add_argument("--receipt-dir", required=True, type=Path)
    parser.add_argument("--reference", required=True, type=Path)
    a = parser.parse_args()
    supplied = json.loads(a.plan.read_bytes())
    plan = Window(**supplied["plan"]["parameters"])
    if (plan.environment != "production" or plan.seal != a.seal or supplied["seal"] != a.seal
            or supplied["plan"] != json.loads(json.dumps(plan.document))
            or manifest_slot.source_identity() != (plan.commit, plan.tree)):
        raise ReviewRequired("Unexpected transition source or sealed window")
    jobs = BoundJobs(one_slot.production_root(), Path.home() / "Library/LaunchAgents", plan.identity,
                     json.loads(a.reference.read_bytes()), seal=plan.seal)
    if not a.receipt_dir.is_dir() or a.receipt_dir.stat().st_mode & 0o077:
        raise ReviewRequired("Use a private, pre-created operation directory")

    def observe():
        snapshot = jobs.observe()
        if a.action == "unload" and snapshot["incident_id"] != plan.incident_sha256:
            raise ReviewRequired("Saved suspension differs from the sealed plan")
        return snapshot

    result = transition(a.receipt_dir, a.action, locks=jobs.locks, observe=observe, invoke=jobs.invoke)
    print(json.dumps({k: v for k, v in result.items() if not k.endswith("_b64")}, indent=2))


if __name__ == "__main__":
    main()
