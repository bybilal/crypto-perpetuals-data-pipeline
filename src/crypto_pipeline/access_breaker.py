"""Durable Binance HTTP 451 suspension. No connectivity probes or automatic reset."""
import argparse
from contextlib import contextmanager
from datetime import datetime,timezone
import fcntl
import json
import os
from pathlib import Path
import tempfile
from urllib.error import HTTPError,URLError
from urllib.parse import urlsplit,parse_qs
from .config import PROJECT_ROOT
from .events import emit,logging_run,current_run_id

STATE_PATH=PROJECT_ROOT/'data/state/binance-access.json'

class Suspended(RuntimeError):
    pass

def utc():return datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')

@contextmanager
def locked():
    STATE_PATH.parent.mkdir(parents=True,exist_ok=True)
    # Stable inode: never delete this lock, including when clearing suspension.
    with STATE_PATH.with_suffix('.lock').open('a') as handle:
        fcntl.flock(handle,fcntl.LOCK_EX)
        try:yield
        finally:fcntl.flock(handle,fcntl.LOCK_UN)

def read(path=None):
    path=STATE_PATH if path is None else path
    if not path.exists():return {'version':1,'suspended':False}
    try:
        state=json.loads(path.read_text())
        if state.get('version')!=1 or type(state.get('suspended')) is not bool:raise ValueError()
        if state['suspended'] and not state.get('first_detected_at'):raise ValueError()
        return state
    except (ValueError,TypeError):
        raise Suspended('Suspension state is invalid; operator review required') from None

def save(state,path=None):
    path=STATE_PATH if path is None else path
    # fsync bytes, atomically replace, then fsync directory for crash durability.
    fd,name=tempfile.mkstemp(dir=path.parent,prefix='.access-')
    try:
        with os.fdopen(fd,'w') as output:
            json.dump(state,output);output.flush();os.fsync(output.fileno())
        os.replace(name,path)
        directory=os.open(path.parent,os.O_RDONLY)
        try:os.fsync(directory)
        finally:os.close(directory)
    finally:
        if os.path.exists(name):os.unlink(name)

def check():
    with locked():
        state=read()
        if state['suspended']:
            emit('access','skipped',execution='skipped',category='rate_limited' if state.get('http_status')==429 else 'access_restricted',evidence=f"confirmed_http_{state.get('http_status')}",reason=state['reason'],first_detected_at=state['first_detected_at'])
            raise Suspended('Binance access suspended; explicit operator clearance required')

def category(error):
    if isinstance(error,HTTPError):
        return 'access_restricted' if error.code in (401,403,418,451) else 'rate_limited' if error.code==429 else 'provider_error'
    return 'network_failure' if isinstance(error,(URLError,TimeoutError)) else 'local_or_data_error'

def request(call,url,prefix):
    parts=urlsplit(url);params=parse_qs(parts.query)
    fields={'endpoint':parts.path,'symbol':params.get('symbol',[None])[0], 'dataset':prefix.rsplit('_',1)[-1]}
    # Serialize provider access with reset/trip: another process cannot pass the gate
    # while a request is discovering a restriction. Existing database locks remain intact.
    with locked():
        state=read()
        if state['suspended']:
            emit('access','skipped',execution='skipped',category='access_restricted',reason=state['reason'],first_detected_at=state['first_detected_at'],**fields)
            raise Suspended('Binance access suspended')
        emit('fetch','attempted',execution='attempted',**fields)
        try:return call(url,prefix)
        except (HTTPError,URLError,TimeoutError) as error:
            code=error.code if isinstance(error,HTTPError) else None
            emit('fetch','request_failure',execution='failed',http_status=code,category=category(error),evidence='confirmed_http_response' if code else 'transport_exception',**fields)
            if code in (401,403,418,429,451):
                state=dict(version=1,suspended=True,reason=f'HTTP {code} provider '+('rate limit' if code==429 else 'access restriction'),first_detected_at=utc(),first_run_id=current_run_id(),http_status=code,**fields)
                try:save(state)
                except OSError as persistence_error:
                    raise RuntimeError(f'HTTP {code} received but suspension persistence failed; stop and repair local state storage') from persistence_error
                emit('access','suspended',execution='failed',category=category(error),evidence=f'confirmed_http_{code}',**state)
            raise

def clear(confirmed):
    if not confirmed:raise ValueError('Explicit permitted-access confirmation required')
    with locked():
        previous=read()
        state={**previous,'version':1,'suspended':False,'cleared_at':utc(),'cleared_run_id':current_run_id()}
        save(state)
        emit('access','cleared',confirmation='operator_asserted_access_permitted',previous=previous)

def main():
    global STATE_PATH
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=['status','clear']);p.add_argument('--confirm-access-permitted',action='store_true')
    p.add_argument('--state-path',type=Path,default=STATE_PATH);p.add_argument('--log-dir',type=Path,default=PROJECT_ROOT/'logs')
    args=p.parse_args()
    STATE_PATH=args.state_path.resolve()
    if args.action=='status':
        with locked():print(json.dumps(read(),indent=2))
        return 0
    if not args.confirm_access_permitted:p.error('clear requires --confirm-access-permitted')
    with logging_run(args.log_dir,human=True):clear(True)
    return 0

if __name__=='__main__':raise SystemExit(main())
