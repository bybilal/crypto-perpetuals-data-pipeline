"""Closure checks use disposable databases, the real precheck transport and a fake scheduler."""

import base64
from contextlib import closing, contextmanager
import json
import sqlite3
import subprocess
import sys

import pytest

from crypto_pipeline import access_breaker
from crypto_pipeline.locking import pipeline_lock
from crypto_pipeline.parallel import journal as j
from crypto_pipeline.parallel import one_slot as slot
from phase2_fixture import setup
from scheduler_sequence import transition, ReviewRequired
import test_canary_transport as peer
from test_canary_transport import local_only  # noqa: F401


@pytest.mark.parametrize(
    "change,offset,expected,alignment,time_state",
    [
        ({"timestamp": 1}, 0, "failed", "off_grid", "stale"),
        ({"timestamp": peer.FOCUS + 86400000}, 0, "failed", "aligned", "future"),
        ({}, 0, "passed", "aligned", "in_window"),
        ({"timestamp": peer.FOCUS - 900000}, 5000, "passed", "aligned", "in_window"),
        ({"timestamp": peer.FOCUS - 900000}, 5001, "failed", "aligned", "stale"),
        ({"timestamp": peer.FOCUS}, -5000, "passed", "aligned", "in_window"),
        ({"timestamp": peer.FOCUS}, -5001, "failed", "aligned", "future"),
        ({"symbol": "1000PEPEUSDT"}, 0, "failed", "unknown", "unknown"),
        ({"timestamp": str(peer.FOCUS)}, 0, "failed", "unknown", "unknown"),
        ({"timestamp": True}, 0, "failed", "unknown", "unknown"),
        ({"sumOpenInterestValue": "Infinity"}, 0, "failed", "unknown", "unknown"),
        ({"sumOpenInterest": "-0.01"}, 0, "failed", "unknown", "unknown"),
    ],
)
@pytest.mark.usefixtures("local_only")
def test_spent_check(
    tmp_path, monkeypatch, change, offset, expected, alignment, time_state
):
    ctx = setup(tmp_path, limits=slot.LIMITS, instruments=peer.REGISTRY)
    slot.marker(tmp_path).touch()
    prior = dict(
        version=1, suspended=True, first_detected_at="fixture", http_status=451
    )
    access_breaker.save(prior, ctx.breaker)
    backup = tmp_path / "backup.sqlite3"
    with (
        closing(sqlite3.connect(ctx.db)) as src,
        closing(sqlite3.connect(backup)) as dst,
    ):
        src.backup(dst)
    slot.arm(
        tmp_path,
        peer.KEY,
        peer.T,
        peer.PIN,
        backup,
        environment="lab",
        now=lambda: peer.T - 60000,
    )
    original = peer.values
    monkeypatch.setattr(
        peer, "values", lambda symbol, ds, t: dict(original(symbol, ds, t), **change)
    )
    with peer.server("fixed") as (port, seen):
        kwargs = dict(environment="lab", loopback=port, now=lambda: peer.FOCUS + offset)
        result = slot.precheck(tmp_path, peer.KEY, peer.PIN, **kwargs)
        assert (result["disposition"], result["alignment"], result["time_state"]) == (
            expected,
            alignment,
            time_state,
        )
        assert result["http_available"] and result["physical_starts"] == 1
        with j.connection(slot.ledger(tmp_path)) as c:
            row = c.execute("SELECT state,result FROM prechecks").fetchone()
        assert (
            row["state"] == expected
            and json.loads(row["result"])["disposition"] == expected
        )
        with pytest.raises(ValueError, match="already claimed"):
            slot.precheck(tmp_path, peer.KEY, peer.PIN, **kwargs)
        assert len(seen) == 1 and access_breaker.read(ctx.breaker) == prior
        assert slot.marker(tmp_path).is_file()


class Jobs:
    def __init__(self, root):
        self.root = root
        self.db = root / "core.sqlite3"
        self.state = root / "jobs.json"
        self.state.write_text(
            json.dumps(
                dict(
                    paused=True,
                    suspended=True,
                    collector_idle=True,
                    catchup_loaded=False,
                    catchup_enabled=False,
                    collector_enabled=True,
                    collector_loaded=True,
                    run_at_load=False,
                    temporary_loaded=False,
                    grant="absent",
                    incident_id="451-original",
                    collector_plist_b64=base64.b64encode(b"ordinary").decode(),
                    catchup_plist_b64=base64.b64encode(b"catch-up").decode(),
                )
            )
        )
        self.rc = 0

    def observe(self):
        return json.loads(self.state.read_text())

    def change(self, **kwargs):
        self.state.write_text(json.dumps(dict(self.observe(), **kwargs)))

    @contextmanager
    def locks(self):
        # Both locks are stable, independent files. Do not delete either on release.
        with pipeline_lock(self.db), pipeline_lock(self.root / "writer"):
            yield

    def invoke(self, action):
        code = """import json,sys
from pathlib import Path
p=Path(sys.argv[1]); s=json.loads(p.read_text())
s['collector_loaded']=sys.argv[2]=='restore'; p.write_text(json.dumps(s))
sys.exit(int(sys.argv[3]))"""
        return subprocess.run(
            [sys.executable, "-c", code, str(self.state), action, str(self.rc)],
            check=False,
        ).returncode

    def step(self, action):
        return transition(
            self.root,
            action,
            locks=self.locks,
            observe=self.observe,
            invoke=self.invoke,
        )


def test_scheduler_rehearsal(tmp_path):
    jobs = Jobs(tmp_path)
    original = jobs.observe()
    assert jobs.step("unload")["collector_loaded"] is False
    jobs.change(grant="open", suspended=False)
    with pytest.raises(ReviewRequired):
        jobs.step("restore")
    jobs.change(grant="sealed", suspended=True, incident_id="new-451")
    with pipeline_lock(jobs.root / "writer"), pytest.raises(RuntimeError):
        jobs.step("restore")
    assert not (tmp_path / "restore-intent.json").exists()
    assert jobs.step("restore") == dict(original, grant="sealed", incident_id="new-451")
    assert json.loads((tmp_path / "restore-result.json").read_text())["exit_code"] == 0


@pytest.mark.parametrize(
    "condition",
    [
        "collector_busy",
        "catchup_loaded",
        "changed_plist",
        "temporary_loaded",
        "already_claimed",
        "grant_unknown",
    ],
)
def test_scheduler_refuses_uncertain_state(tmp_path, condition):
    jobs = Jobs(tmp_path)
    if condition == "collector_busy":
        with pipeline_lock(jobs.db), pytest.raises(RuntimeError):
            jobs.step("unload")
        assert not (tmp_path / "unload-intent.json").exists()
        return
    if condition == "already_claimed":
        (tmp_path / "unload-intent.json").write_text(json.dumps(jobs.observe()))
        with pytest.raises(FileExistsError):
            jobs.step("unload")
        assert jobs.observe()["collector_loaded"]
        return
    jobs.step("unload")
    jobs.change(
        **{
            "changed_plist": {"collector_plist_b64": "different"},
            "temporary_loaded": {"temporary_loaded": True},
            "catchup_loaded": {"catchup_loaded": True},
            "grant_unknown": {"grant": "unknown"},
        }[condition]
    )
    with pytest.raises(ReviewRequired):
        jobs.step("restore")
    assert not jobs.observe()["collector_loaded"]


@pytest.mark.parametrize("action", ["unload", "restore"])
def test_scheduler_uncertain_command_inspects_no_replay(tmp_path, action):
    jobs = Jobs(tmp_path)
    if action == "restore":
        jobs.step("unload")
    jobs.rc = 9
    with pytest.raises(ReviewRequired, match="returned 9"):
        jobs.step(action)
    receipt = json.loads((tmp_path / f"{action}-result.json").read_text())
    assert receipt["exit_code"] == 9 and receipt["after"]["collector_loaded"] == (
        action == "restore"
    )
    with pytest.raises(ReviewRequired):
        jobs.step(action)
    if action == "unload":
        jobs.rc = 0
        assert jobs.step("restore")["collector_loaded"]


def test_scheduler_interrupted_after_change(tmp_path):
    jobs = Jobs(tmp_path)

    def times_out(action):
        jobs.invoke(action)
        raise subprocess.TimeoutExpired("fixture", 1)

    with pytest.raises(ReviewRequired, match="outcome uncertain"):
        transition(
            tmp_path, "unload", locks=jobs.locks, observe=jobs.observe, invoke=times_out
        )
    receipt = json.loads((tmp_path / "unload-result.json").read_text())
    assert (
        receipt["exit_code"] is None and receipt["after"]["collector_loaded"] is False
    )
    assert jobs.step("restore")["collector_loaded"]
