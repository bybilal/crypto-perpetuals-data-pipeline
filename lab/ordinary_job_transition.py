"""Temporarily unload or restore the ordinary collector for one separately approved slot."""

import argparse
import base64
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import plistlib
import re
import sqlite3
import subprocess
from types import SimpleNamespace

from crypto_pipeline.locking import pipeline_lock
from crypto_pipeline.parallel import one_slot
from crypto_pipeline.parallel.writer import writer_lock
from scheduler_sequence import ReviewRequired, transition


def launchctl(*args):
    return subprocess.run(
        ["/bin/launchctl", *args], capture_output=True, text=True, timeout=10
    )


def job_state(ctl, domain, label):
    result = ctl("print", f"{domain}/{label}")
    if (
        result.returncode == 113
        and f'Could not find service "{label}"' in result.stderr
    ):
        return False, True
    if result.returncode:
        raise ReviewRequired(
            f"unverified launchd state for {label}: exit {result.returncode}"
        )
    state = re.search(r"^\s*state = ([^\n]+)$", result.stdout, re.M)
    idle = bool(
        state
        and state[1].strip() == "not running"
        and not re.search(r"^\s*pid = \d+", result.stdout, re.M)
    )
    return True, idle


def grant_status(path, token):
    if not path.exists():
        return "absent"
    with closing(
        sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True)
    ) as c:
        c.execute("PRAGMA query_only=ON")
        c.execute("BEGIN")
        if c.execute(
            "SELECT 1 FROM slot WHERE token<>? AND restored IS NULL LIMIT 1", (token,)
        ).fetchone():
            return "unknown"
        row = c.execute(
            "SELECT state,restored FROM slot WHERE token=?", (token,)
        ).fetchone()
        if row is None:
            return "absent"
        return (
            "sealed"
            if row[1] is not None and row[0] not in ("armed", "claimed")
            else "open"
        )


class MacJobs:
    def __init__(self, root, directory, token, reference, ctl=launchctl):
        self.root, self.directory, self.token = root, directory, token
        self.reference, self.ctl = reference, ctl
        self.domain = f"gui/{os.getuid()}"

    @contextmanager
    def locks(self):
        with (
            pipeline_lock(one_slot.db_file(self.root)),
            writer_lock(SimpleNamespace(ops=self.root / "data/state/dispatch.sqlite3")),
        ):
            yield

    def observe(self):
        overrides = self.ctl("print-disabled", self.domain)
        overrides.check_returncode()
        saved = {}
        for name in ("collector", "catchup"):
            label = "com.crypto-pipeline." + name
            raw = (self.directory / (label + ".plist")).read_bytes()
            job = plistlib.loads(raw)
            if (
                hashlib.sha256(raw).hexdigest()
                != self.reference["jobs"][name]["sha256"]
                or job.get("Label") != label
                or job.get("RunAtLoad") is not False
            ):
                raise ReviewRequired(f"reviewed {name} plist differs")
            enabled = re.search(
                r'^\s*"' + re.escape(label) + r'"\s*=>\s*(enabled|disabled)\s*$',
                overrides.stdout,
                re.M,
            )
            if not enabled:
                raise ReviewRequired(f"unknown {name} override")
            loaded, idle = job_state(self.ctl, self.domain, label)
            saved.update(
                {
                    name + "_plist_b64": base64.b64encode(raw).decode(),
                    name + "_loaded": loaded,
                    name + "_enabled": enabled[1] == "enabled",
                    name + "_idle": idle,
                }
            )
        saved["temporary_loaded"], _ = job_state(
            self.ctl, self.domain, "com.crypto-pipeline.one-slot." + self.token
        )
        incident = one_slot.incident(self.root)
        raw = incident.read_bytes()
        state = json.loads(raw)
        saved.update(
            paused=one_slot.marker(self.root).is_file(),
            suspended=state.get("suspended"),
            incident_id=hashlib.sha256(raw).hexdigest(),
            run_at_load=False,
            grant=grant_status(one_slot.ledger(self.root), self.token),
        )
        return saved

    def invoke(self, action):
        if action == "unload":
            return self.ctl(
                "bootout", self.domain + "/com.crypto-pipeline.collector"
            ).returncode
        return self.ctl(
            "bootstrap",
            self.domain,
            str(self.directory / "com.crypto-pipeline.collector.plist"),
        ).returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("unload", "restore"))
    parser.add_argument("--pin", required=True)
    parser.add_argument("--token", required=True)
    parser.add_argument("--receipt-dir", type=Path, required=True)
    parser.add_argument("--reference", type=Path, required=True)
    args = parser.parse_args()
    if one_slot.revision() != args.pin or not re.fullmatch(
        "[a-zA-Z0-9-]{8,72}", args.token
    ):
        parser.error("candidate revision or token mismatch")
    if not args.receipt_dir.is_dir() or args.receipt_dir.stat().st_mode & 0o077:
        parser.error("use a private pre-created operation directory")
    ref = json.loads(args.reference.read_text())
    jobs = MacJobs(
        one_slot.production_root(), Path.home() / "Library/LaunchAgents", args.token, ref
    )

    def observe():
        state = jobs.observe()
        if args.action == "unload" and state["incident_id"] != ref["incident_sha256"]:
            raise ReviewRequired("saved restriction differs")
        return state

    result = transition(
        args.receipt_dir,
        args.action,
        locks=jobs.locks,
        observe=observe,
        invoke=jobs.invoke,
    )
    print(
        json.dumps(
            {k: v for k, v in result.items() if not k.endswith("_b64")}, sort_keys=True
        )
    )


if __name__ == "__main__":
    main()
