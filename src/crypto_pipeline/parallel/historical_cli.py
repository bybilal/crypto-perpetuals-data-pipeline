"""Prepare, inspect or run one finite historical batch."""
import argparse
from contextlib import closing
import json
from pathlib import Path
from .historical import Batch
from .historical_access import Authority
from .historical_plan import Grant, plan
from .manifest import packed
from .manifest_readback import readonly


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    cmds = parser.add_subparsers(dest="action", required=True)
    prepare = cmds.add_parser("plan", help="Read a range specification and print the sealed plan")
    prepare.add_argument("root", type=Path)
    prepare.add_argument("spec", type=Path)
    for name in ("status", "batch", "settle-copy"):
        cmd = cmds.add_parser(name)
        cmd.add_argument("root", type=Path)
        cmd.add_argument("plan", type=Path)
        cmd.add_argument("--seal", required=True)
        if name == "settle-copy":
            cmd.add_argument("--attempt", required=True)
        if name == "batch":
            mode = cmd.add_mutually_exclusive_group(required=True)
            mode.add_argument("--loopback-port", type=int)
            mode.add_argument("--approval", type=Path)
            cmd.add_argument("--approval-sha256")
    args = parser.parse_args(argv)
    if args.action == "plan":
        params = json.loads(args.spec.read_bytes())
        grant = plan(args.root / "data/db/market_data.sqlite3", **params)
        print(packed({"seal": grant.seal, "grant": grant.document}))
        return
    record = json.loads(args.plan.read_bytes())
    grant = Grant.load(packed(record["grant"]), args.seal)
    if args.seal != record["seal"]:
        parser.error("Envelope seal differs")
    if args.action == "status":
        with closing(readonly(args.root / "data/state/dispatch.sqlite3")) as db:
            exists = db.execute("SELECT 1 FROM sqlite_schema WHERE name='historical_grants'").fetchone()
            row = db.execute("SELECT seal,state,next_page,reason FROM historical_grants WHERE token=?",
                           (grant.token,)).fetchone() if exists else None
            if row and row["seal"] != grant.seal:
                parser.error("Stored grant has another seal")
            from .historical_report import report
            print(packed(report(args.root, grant)))
    elif args.action == "settle-copy":
        print(packed(Batch(args.root, grant).settle_copy(args.attempt)))
    else:
        auth = Authority(args.approval, args.approval_sha256) if args.approval else None
        print(packed(Batch(args.root, grant, port=args.loopback_port, authority=auth).run()))


if __name__ == "__main__":
    main()
