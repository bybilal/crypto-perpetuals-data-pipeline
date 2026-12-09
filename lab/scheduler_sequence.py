"""Offline-rehearsable ordinary-job transitions for the documented single calendar slot.

The caller supplies observations, the two stable locks and a checked scheduler adapter.
There is deliberately no live scheduler entry point in this module.
"""

import json
import os


class ReviewRequired(RuntimeError):
    pass


def save_once(path, value):
    # A durable intent before the command prevents a restart from issuing it twice.
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    with_directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(with_directory)
    finally:
        os.close(with_directory)


def safe_state(state, *, loaded):
    # Unknown values fail closed. Snapshots include the exact bytes of both plists.
    required = {
        "paused": True,
        "suspended": True,
        "collector_idle": True,
        "catchup_loaded": False,
        "catchup_enabled": False,
        "collector_enabled": True,
        "collector_loaded": loaded,
        "run_at_load": False,
        "temporary_loaded": False,
    }
    if any(state.get(key) is not value for key, value in required.items()):
        raise ReviewRequired("unexpected job, writer, pause or suspension state")
    if not all(
        state.get(key)
        for key in ("collector_plist_b64", "catchup_plist_b64", "incident_id")
    ):
        raise ReviewRequired("original configuration or incident evidence missing")


def transition(directory, action, *, locks, observe, invoke):
    """Perform one checked ordinary-job transition with both nonblocking locks held.

    A fresh private directory identifies one proposal. A claimed command is never replayed.
    observe() must distinguish a sealed/absent grant from an unknown or open grant.
    """
    if action not in ("unload", "restore"):
        raise ValueError("unexpected scheduler action")
    with locks():
        before = observe()
        safe_state(before, loaded=action == "unload")
        if action == "unload":
            if before.get("grant") != "absent":
                raise ReviewRequired("pre-existing or ambiguous grant")
        else:
            original = json.loads((directory / "unload-intent.json").read_text())
            if any(
                before[key] != original[key]
                for key in ("collector_plist_b64", "catchup_plist_b64")
            ):
                raise ReviewRequired("original plist bytes differ")
            if before.get("grant") not in ("absent", "sealed"):
                raise ReviewRequired("grant restoration not verified")
            # A new provider stop must survive cleanup unchanged.
            if (
                before["grant"] == "absent"
                and before["incident_id"] != original["incident_id"]
            ):
                raise ReviewRequired("unattributed change before grant creation")
        save_once(directory / f"{action}-intent.json", before)
        try:
            rc = invoke(action)
        except Exception as exc:
            # A timed out or interrupted client may already have changed the job.
            outcome = {"exit_code": None, "command_error": type(exc).__name__}
            try:
                outcome["after"] = observe()
            except Exception as inspection:
                outcome["inspection_error"] = type(inspection).__name__
            save_once(directory / f"{action}-result.json", outcome)
            raise ReviewRequired(
                "scheduler command outcome uncertain; inspect, do not replay"
            ) from exc
        try:
            after = observe()
        except Exception as exc:
            save_once(
                directory / f"{action}-result.json",
                {"exit_code": rc, "inspection_error": type(exc).__name__},
            )
            raise ReviewRequired("scheduler state verification failed") from exc
        save_once(
            directory / f"{action}-result.json", {"exit_code": rc, "after": after}
        )
        if rc != 0:
            raise ReviewRequired(f"{action} returned {rc}; inspect recorded state")
        safe_state(after, loaded=action == "restore")
        for key in ("collector_plist_b64", "catchup_plist_b64", "incident_id", "grant"):
            if before[key] != after[key]:
                raise ReviewRequired(
                    "configuration, grant or stop changed during transition"
                )
        return after
