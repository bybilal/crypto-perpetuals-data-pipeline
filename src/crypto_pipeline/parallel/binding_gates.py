"""Local evidence checks at the production boundary. These controls never grant provider clearance."""

from contextlib import closing
from dataclasses import dataclass, field
import fcntl
import json
import os
from pathlib import Path
import subprocess
import time
import threading
from types import SimpleNamespace

from .. import access_breaker
from . import completed_canary, journal, one_slot
from .bound_window import BoundSlot, CANARY, checked_root, file_hash
from .capture import finalized
from .http_adapter import HOST, Transport, url_path
from .manifest_readback import readonly
from .manifest_slot import ManifestContext
from .writer import validate, verify_marker
from .storage_budget import Budget


def legacy_jobs():
    """Require the reviewed ordinary handoff: collector enabled/unloaded, catch-up disabled/unloaded."""
    domain = f"gui/{os.getuid()}"
    command = ["/bin/launchctl"]
    flags = subprocess.run(command + ["print-disabled", domain], check=True, capture_output=True,
                           text=True, timeout=3).stdout
    paths = []
    for name in ("collector", "catchup"):
        label = "com.crypto-pipeline." + name
        expected = "enabled" if name == "collector" else "disabled"
        if not any(line.strip() == f'"{label}" => {expected}' for line in flags.splitlines()):
            raise ValueError("Legacy job override differs or is unknown: " + label)
        result = subprocess.run(command + ["print", domain + "/" + label], capture_output=True,
                                text=True, timeout=3)
        if result.returncode != 113 or "Could not find service" not in result.stderr + result.stdout:
            raise ValueError("Legacy job still loaded or status unavailable: " + label)
        paths.append(Path.home() / "Library/LaunchAgents" / (label + ".plist"))
    return paths


def assert_canary_closed(root):
    with closing(readonly(one_slot.ledger(root))) as db:
        if db.execute("SELECT 1 FROM slot WHERE restored IS NULL").fetchone():
            raise ValueError("An earlier two-contract grant is still open")


def quiescent(db):
    if (db.execute("SELECT 1 FROM operations WHERE status IN ('running','pending_review')").fetchone()
            or db.execute("SELECT 1 FROM active_local").fetchone()
            or db.execute("SELECT 1 FROM attempts WHERE state IN ('admitted','captured','commit_unconfirmed')").fetchone()
            or db.execute("SELECT 1 FROM episodes WHERE resume IS NULL").fetchone()):
        raise ValueError("Shared worker, pending evidence or operations pause requires review")


def verify_canary(root, window):
    """Prove the four original physical pages resolved to the pinned canary's 100 exact rows."""
    assert_canary_closed(root)
    token = window.canary_token
    with closing(readonly(one_slot.ledger(root))) as db:
        row = db.execute("SELECT * FROM slot WHERE token=?", (token,)).fetchone()
        precheck = db.execute("SELECT state,result FROM prechecks WHERE token=?", (token,)).fetchone()
        if not row or row["state"] != "success" or row["restored"] is None or not precheck:
            raise ValueError("Missing successful restored two-contract Engine V2 evidence")
        plan = json.loads(row["plan"])
        production = window.environment == "production"
        expected = "production" if production else "lab"
        revision = completed_canary.REVISION if production else CANARY
        if (window.environment not in ("production", "binding-rehearsal") or plan["environment"] != expected
                or plan["revision"] != revision or plan["root"] != str(root)
                or precheck["state"] != "passed" or json.loads(precheck["result"])["physical_starts"] != 1):
            raise ValueError("Two-contract proof belongs to a different boundary")
        wires = dict(db.execute("SELECT route,aid FROM wires WHERE token=?", (token,)))
        result = json.loads(row["result"])
        if not result.get("workers_drained") or result.get("target_members") != 100 or not 4 <= len(wires) <= 5:
            raise ValueError("Incomplete submitted canary")
        pages = completed_canary.publication(root, row, plan, precheck, wires) if production else {}
    ctx = SimpleNamespace(raw=root / "data/raw", limits=one_slot.LIMITS)
    with closing(readonly(one_slot.db_file(root))) as core, closing(readonly(root / "data/state/dispatch.sqlite3")) as ops:
        for task in one_slot.targets(row["t"]):
            if task.dataset == "metadata" and not production:
                continue
            route = task.symbol + "/" + task.dataset
            aid = wires.get(route)
            if not aid:
                raise ValueError("Missing canary request reservation")
            start = ops.execute("SELECT detail FROM events WHERE op=? AND attempt=? AND kind='http_start'",
                                (token, aid)).fetchone()
            host = HOST if expected == "production" else "127.0.0.1"
            if not start or json.loads(start[0]).get("path") != url_path(task) or json.loads(start[0]).get("host") != host:
                raise ValueError("Canary physical destination or path mismatch")
            ack = ops.execute("SELECT 1 FROM events WHERE op=? AND attempt=? "
                              "AND kind IN ('write_ack','readback_ack')", (token, aid)).fetchone()
            owned = core.execute("SELECT * FROM v2_capture_commits WHERE operation=? AND attempt=?", (token, aid)).fetchone()
            if not ack or not owned:
                raise ValueError("Missing canary canonical acknowledgement")
            receipt, path, data = finalized(ctx, aid)
            members, count = validate(task, receipt, data)
            if receipt["operation"] != token or receipt["transport"]["request_path"] != url_path(task):
                raise ValueError("Canary receipt route or operation differs")
            dispositions = json.loads(owned["dispositions"])
            if task.dataset != "metadata" and (count != 25 or {m[2] for m in members if m[3] == "valid"} != set(task.targets)
                    or any(d[1] not in ("inserted", "matching") for d in dispositions)):
                raise ValueError("Canary exact target or source mismatch")
            if production:
                page = pages[route]
                source = owned["metadata_id" if task.dataset == "metadata" else "source_id"]
                if ((aid, source, receipt["sha256"], count) !=
                        (page["attempt"], page["source_id"], page["sha256"], page["returned"])):
                    raise ValueError("Canary source differs from verified publication")
                if task.dataset != "metadata" and any(d[1:] != ["inserted", source] for d in dispositions):
                    raise ValueError("Canonical owner differs from verified canary insert")
            verify_marker(core, owned, task, path.relative_to(root).as_posix(), receipt, members)


def saved_restriction(path):
    state = access_breaker.read(path)
    return (state["suspended"] is True and bool(state.get("first_run_id"))
            and state.get("http_status") in (401, 403, 418, 429, 451))


def clearance(root, prior):
    path = one_slot.incident(root)
    if not path.is_file() or not one_slot.marker(root).is_file():
        raise ValueError("Saved incident and regular collector pause marker are required")
    state = access_breaker.read(path)
    old = json.loads(prior)
    keys = {"suspended", "cleared_at", "cleared_run_id"}
    if (state["suspended"] is not False or not state.get("cleared_run_id") or not state.get("cleared_at")
            or {k: v for k, v in state.items() if k not in keys} != {k: v for k, v in old.items() if k not in keys}):
        raise ValueError("Reviewed incident has no matching explicit clearance")


def restore_incident(root, prior):
    """Restore only the authorized cleared incident. A newer stop owns its own evidence."""
    path = one_slot.incident(root)
    if not path.is_file() or not one_slot.marker(root).is_file():
        raise ValueError("Missing incident or ordinary pause marker; review before restoration")
    with path.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = access_breaker.read(path)
        if state["suspended"]:
            if not saved_restriction(path):
                raise ValueError("Unattributed suspension; preserve it and review restoration")
            return "prior_preserved" if path.read_bytes() == prior else "other_stop_preserved"
        clearance(root, prior)
        temp = path.with_name("bound-restore-" + str(os.getpid()) + ".tmp")
        with temp.open("xb") as out:
            os.fchmod(out.fileno(), 0o600)
            out.write(prior)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temp, path)
        journal.fsync_dir(path.parent)
        if path.read_bytes() != prior:
            raise OSError("Restored incident digest differs")
        return "prior_restored"


class BoundTransport(Transport):
    """Use the existing fixed-host verified TLS path. No URL, proxy or precheck override."""
    def __post_init__(self):
        if not isinstance(self.scope, BoundSlot) or self.loopback_port is not None:
            raise ValueError("Expected a sealed bound slot with fixed TLS destination")
        if self.scope.environment != "production":
            raise ValueError("Fixed provider transport requires production binding")


@dataclass(frozen=True)
class BoundContext(ManifestContext):
    workers_started: threading.Event = field(default_factory=threading.Event, compare=False)
    canonical_registry = True
    requires_page_readback = True

    def __post_init__(self):
        if not isinstance(self.manifest_slot, BoundSlot):
            raise ValueError("A window-bound manifest is required")
        checked_root(self.root, self.manifest_slot.environment)

    @property
    def offline_collection(self):
        return self.manifest_slot.environment != "production"


@dataclass(frozen=True)
class Deployment:
    root: Path
    environment: str
    port: int | None = None
    meter: Budget | None = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        checked_root(self.root, self.environment)
        if self.environment == "production":
            if self.port is not None:
                raise ValueError("Production has one fixed TLS destination")
        elif type(self.port) is not int or not 1 <= self.port <= 65535:
            raise ValueError("Rehearsal requires a literal loopback peer")

    context_type = BoundContext

    @property
    def host(self):
        return HOST if self.environment == "production" else "127.0.0.1"

    def jobs(self):
        return legacy_jobs() if self.environment == "production" else []

    def transport(self, account, slot):
        if slot.environment != self.environment:
            raise ValueError("Transport environment differs from the sealed grant")
        if self.environment == "production":
            return BoundTransport(account, None, slot)
        return Transport(account, self.port, slot)

    def require_admission(self, db, slot, now_ms, deadline, *, stage="calendar_admission", attempt=None, reserve_bytes=0):
        row = db.execute("SELECT w.state,w.prior,w.free_bytes,w.seal,s.state slot_state "
                         "FROM bound_windows w JOIN bound_schedule s ON s.window_id=w.id "
                         "WHERE s.token=?", (slot.token,)).fetchone()
        if (not row or row["state"] != "ready" or row["slot_state"] != "claimed" or row["seal"] != slot.window_seal
                or now_ms >= slot.utc_ms + 135000 or time.monotonic() >= deadline):
            raise ValueError("Session paused, spent or beyond admission")
        clearance(self.root, row["prior"])
        if (self.root / "data/state/evidence-stop").exists() or db.execute("SELECT stop FROM config").fetchone()[0]:
            raise ValueError("Shared evidence stop is active")
        if self.meter is None:
            raise ValueError("missing window storage meter")
        self.meter.check(stage, attempt=attempt, reserve_bytes=reserve_bytes)

    def check_totals(self, db, slot):
        calls, metadata, size = db.execute(
            "SELECT count(*),coalesce(sum(w.dataset='metadata'),0),coalesce(sum(w.reserved_bytes),0) "
            "FROM manifest_wires w JOIN bound_schedule s ON s.token=w.token WHERE s.window_id=?",
            (slot.window_id,)).fetchone()
        slots = db.execute("SELECT count(*) FROM bound_schedule WHERE window_id=?", (slot.window_id,)).fetchone()[0]
        if metadata > 1 or calls > 40 * slots + 1 or size > 40 * slots * 196608 + 2097152:
            raise ValueError("Sealed session request or entity budget exceeded")
