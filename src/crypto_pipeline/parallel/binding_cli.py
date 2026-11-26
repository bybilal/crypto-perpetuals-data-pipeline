"""Render finite operator plans or operate an already approved production window."""

import argparse
import json
from pathlib import Path
import sys

from . import production_binding as binding
from .binding_gates import Deployment
from .bound_window import Window
from .one_slot import production_root


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    create = actions.add_parser("plan", help="Print a proposed immutable plan; reads no database")
    for field in ("identity", "commit", "tree", "canary-token", "incident-sha256", "approval-ref", "eligibility-ref"):
        create.add_argument("--" + field, required=True)
    create.add_argument("--first-ms", type=int, required=True)
    create.add_argument("--slots", type=int, required=True)
    create.add_argument("--prior-window")
    for action in ("prepare", "plist", "enable", "tick", "pause", "close", "reconcile", "repair", "status"):
        sub = actions.add_parser(action)
        sub.add_argument("value", help="Plan JSON path for prepare/plist, sealed window ID for other actions")
        sub.add_argument("--seal", required=True)
        if action == "prepare":
            sub.add_argument("--backup", required=True, type=Path)
        if action == "repair":
            sub.add_argument("--token", required=True)
            sub.add_argument("--attempt", required=True)
    args = vars(parser.parse_args(argv))
    action = args.pop("action")
    if action == "plan":
        plan = Window(**args, environment="production")
        result = {"seal": plan.seal, "plan": plan.document}
    else:
        seal, value = args["seal"], args["value"]
        if action in ("prepare", "plist"):
            supplied = json.loads(Path(value).read_bytes())
            plan = Window(**supplied["plan"]["parameters"])
            if (supplied["seal"] != seal or plan.seal != seal or plan.environment != "production"
                    or supplied["plan"] != json.loads(json.dumps(plan.document))):
                raise ValueError("Plan file differs from approved seal")
            if action == "plist":
                sys.stdout.buffer.write(plan.plist(production_root()))
                return 0
        deployment = Deployment(production_root(), "production")
        if action == "prepare":
            result = binding.prepare(deployment, plan, seal, args["backup"])
        elif action in ("pause", "enable", "close"):
            result = binding.control(deployment, value, seal, action)
        elif action == "repair":
            result = binding.local_repair(deployment, value, seal, args["token"], args["attempt"])
        else:
            result = getattr(binding, action)(deployment, value, seal)
    print(json.dumps(result, indent=2, sort_keys=True))
    if action == "tick" and result["state"] in ("unresolved", "incomplete", "previous_claim_requires_review", "lock_busy"):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
