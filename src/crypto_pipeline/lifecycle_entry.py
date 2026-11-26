"""Opt-in entrypoint. Exact launchd fire time is intentionally unknown."""
import argparse
import json
from pathlib import Path
from uuid import uuid4
from .config import PROJECT_ROOT
from .cycle_collector import run

def identity(trigger,token=None):
    if trigger not in ('manual','launchd','unknown'):raise ValueError('Invalid trigger')
    return trigger+':'+(token or uuid4().hex)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',type=Path,default=PROJECT_ROOT)
    p.add_argument('--trigger',choices=('manual','launchd','unknown'),default='unknown')
    p.add_argument('--invocation-token',help='Reuse ONLY to inspect/deduplicate the same invocation, never auto-replay')
    a=p.parse_args()
    from . import access_breaker
    access_breaker.STATE_PATH=a.root/'data/state/binance-access.json'
    result=run(a.root/'data/db/market_data.sqlite3',a.root/'data/raw',a.root/'logs',identity(a.trigger,a.invocation_token),trigger=a.trigger)
    print(json.dumps(result))
    return 0
if __name__=='__main__':raise SystemExit(main())
