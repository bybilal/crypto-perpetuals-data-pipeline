import hashlib
import plistlib
import sqlite3
import subprocess

import pytest

from ordinary_job_transition import MacJobs, grant_status, job_state
from scheduler_sequence import ReviewRequired, transition


def test_checked_mac_adapter_with_disposable_jobs(tmp_path):
    state = tmp_path / "data/state"
    state.mkdir(parents=True)
    (state / "operator-paused").touch()
    incident = state / "binance-access.json"
    incident.write_text('{"suspended":true}')
    loaded = {"com.crypto-pipeline.collector"}
    reference = {"jobs": {}}
    for name in ("collector", "catchup"):
        label = "com.crypto-pipeline." + name
        raw = plistlib.dumps({"Label": label, "RunAtLoad": False})
        (tmp_path / (label + ".plist")).write_bytes(raw)
        reference["jobs"][name] = {"sha256": hashlib.sha256(raw).hexdigest()}

    def ctl(action, *args):
        output = ""
        rc = 0
        if action == "print-disabled":
            output = '"com.crypto-pipeline.collector" => enabled\n"com.crypto-pipeline.catchup" => disabled'
        elif action == "print":
            label = args[0].split("/")[-1]
            if label not in loaded:
                return subprocess.CompletedProcess(
                    [], 113, "", f'Could not find service "{label}" in domain'
                )
            output = "  state = not running"
        elif action == "bootout":
            loaded.remove("com.crypto-pipeline.collector")
        elif action == "bootstrap":
            assert args[-1].endswith("com.crypto-pipeline.collector.plist")
            loaded.add("com.crypto-pipeline.collector")
        return subprocess.CompletedProcess([], rc, output, "")

    jobs = MacJobs(tmp_path, tmp_path, "fixture-slot", reference, ctl=ctl)
    args = dict(locks=jobs.locks, observe=jobs.observe, invoke=jobs.invoke)
    assert not transition(tmp_path, "unload", **args)["collector_loaded"]
    assert transition(tmp_path, "restore", **args)["collector_loaded"]
    assert (state / "writer.lock").is_file()


def test_unknown_job_and_grant_are_never_idle_or_absent(tmp_path):
    def unavailable(*args):
        return subprocess.CompletedProcess([], 113, "", "domain unavailable")

    with pytest.raises(ReviewRequired):
        job_state(unavailable, "gui/123", "job")
    p = tmp_path / "ledger.sqlite3"
    with sqlite3.connect(p) as c:
        c.execute("CREATE TABLE slot(token,state,restored)")
        c.execute("INSERT INTO slot VALUES('a','claimed',NULL)")
    assert grant_status(p, "b") == "unknown" and grant_status(p, "a") == "open"
    with sqlite3.connect(p) as c:
        c.execute("UPDATE slot SET state='unresolved',restored=1")
    assert grant_status(p, "a") == "sealed" and grant_status(p, "b") == "absent"
