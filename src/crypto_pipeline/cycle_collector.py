"""Opt-in serial collector wrapper. Requires explicitly migrated target DB.

Not installed as a CLI or scheduled job. Caller supplies verified invocation ID,
explicit paths and optional scheduling evidence. Never automatically resumes a
previously claimed execution. An unfinished crash remains running/unknown.
"""
import sqlite3
import hashlib
from pathlib import Path
from .config import PROJECT_ROOT
from threading import Lock
_process_lock = Lock()
from contextlib import closing
from time import time_ns
from . import access_breaker,binance,cli,cycles
from .locking import pipeline_lock
from .lineage import tracked_run
from .events import emit, logging_run
from .config import SYMBOLS
from . import regular_control

METADATA_TTL_MS = 24 * 60 * 60 * 1000


def cached_metadata(connection, raw_dir, now_ms, *, project_root=None, symbols=None):
    """Reuse only the indexed, recent snapshot backing both configured contracts."""
    # The loader validated contract filters and selected symbol membership on initial indexing.
    symbols = SYMBOLS if symbols is None else symbols
    root = PROJECT_ROOT if project_root is None else project_root
    placeholders = ",".join("?" for _ in symbols)
    row = connection.execute(f"""
        SELECT m.id, m.file_path, m.sha256, m.retrieved_at_ms
        FROM contracts c JOIN metadata_sources m ON m.id=c.source_id
        WHERE c.symbol IN ({placeholders}) AND c.retrieved_at_ms=m.retrieved_at_ms
        GROUP BY m.id HAVING count(*)=?
    """, (*symbols, len(symbols))).fetchone()
    if row is None or not 0 <= now_ms - row[3] < METADATA_TTL_MS:
        return None
    path = (root / row[1]).resolve()
    if (path.parent != raw_dir.resolve() if project_root is None else not path.is_relative_to(raw_dir.resolve())) or not path.is_file():
        return None
    if hashlib.sha256(path.read_bytes()).hexdigest() != row[2]:
        raise ValueError("Cached exchangeInfo differs from its indexed SHA-256")
    return dict(metadata_source_id=row[0], file_path=row[1], sha256=row[2], retrieved_at_ms=row[3])


def _run(db_path,raw_dir,log_dir,execution_id,scheduled_ms=None,trigger=None,clock=lambda:time_ns()//1000000):
    if not db_path.is_file():raise ValueError('Existing migrated DB required')
    # One stable DB lock covers accounting and legacy serial ingestion. No queue.
    with pipeline_lock(db_path),closing(sqlite3.connect(db_path,timeout=0.25)) as c:
        c.execute('PRAGMA foreign_keys=ON')
        if c.execute('SELECT version FROM collection_schema_version').fetchall()!=[(2,)]:raise ValueError('Lifecycle migration required')
        # Duplicate handling happens before a new gate read; no second decision.
        prior=c.execute('SELECT cycle_id,scheduled_ms,trigger FROM collection_cycles WHERE execution_id=?',(execution_id,)).fetchone()
        if prior:
            if prior[1:]!=(scheduled_ms,trigger):raise ValueError('Conflicting duplicate invocation')
            return {'cycle_id':prior[0],'duplicate':True}
        with access_breaker.locked():
            try:
                state=access_breaker.read();gate='suspended' if state['suspended'] else 'allowed'
            except access_breaker.Suspended:
                state={};gate='unknown'
        if gate == 'allowed' and trigger == 'launchd':
            pause_reason = regular_control.reason()
            if pause_reason or not access_breaker.STATE_PATH.is_file():
                gate = 'suspended' if pause_reason else 'unknown'
                state = {}
        tasks=[(s,d) for s in SYMBOLS for d in ('oi','klines')]+[('exchange','metadata')]
        key,_=cycles.begin(c,execution_id,clock(),tasks,gate,scheduled_ms,trigger,state.get('first_run_id'))
        if gate!='allowed':return {'cycle_id':key,'outcome':'skipped'}
        original=binance.request_and_save
        old=(cli.DB_PATH,cli.RAW_DIR,cli.loader.DB_PATH,cli.loader.RAW_DIR,binance.RAW_DIR)
        def observed(url,prefix):
            symbol,dataset=prefix.rsplit('_',1) if '_' in prefix else ('exchange','metadata')
            if (symbol,dataset) not in tasks:symbol,dataset='exchange','metadata'
            cycles.transition(c,key,symbol,dataset,'requested')
            try:
                data,raw=original(url,prefix)
            except BaseException as error:
                category=access_breaker.category(error)
                cycles.transition(c,key,symbol,dataset,'failed',category)
                with c:c.execute('INSERT INTO collection_responses VALUES(?,?,?,?,?,?,NULL)',(key,symbol,dataset,clock(),'failed',getattr(error,'code',None)))
                raise
            with c:c.execute('INSERT INTO collection_responses VALUES(?,?,?,?,?,?,?)',(key,symbol,dataset,clock(),'response_received',None,str(raw)))
            raw=Path(raw).resolve()
            digest=hashlib.sha256(raw.read_bytes()).hexdigest() if raw.is_file() else None
            with c:c.execute('INSERT INTO collection_captures VALUES(?,?,?,?,?,?,NULL)',(key,symbol,dataset,str(raw),digest,clock()))
            cycles.transition(c,key,symbol,dataset,'succeeded')
            return data,raw
        try:
            binance.request_and_save=observed
            cli.DB_PATH=cli.loader.DB_PATH=db_path
            cli.RAW_DIR=cli.loader.RAW_DIR=binance.RAW_DIR=raw_dir
            with logging_run(log_dir,human=True) as run_id:
                with tracked_run(db_path,run_id,False):
                    with c:c.execute('INSERT INTO collection_run_links VALUES(?,?)',(key,run_id))
                    cached = cached_metadata(c, raw_dir, clock()) if trigger == "launchd" else None
                    if cached:
                        cycles.transition(c, key, "exchange", "metadata", "skipped")
                        emit("metadata", "cache_hit", cycle_id=key, ttl_ms=METADATA_TTL_MS, **cached)
                        cli.run_pipeline(limit=25, coverage=True, fetch_metadata=False)
                    else:
                        cli.run_pipeline(limit=25, coverage=True)
        except BaseException as failure:
            for symbol,dataset in c.execute("SELECT symbol,dataset FROM collection_tasks WHERE cycle_id=? AND outcome IN ('planned','requested')",(key,)).fetchall():
                cycles.transition(c,key,symbol,dataset,'interrupted')
            cycles.finish(c,key,clock())
            # Fetch success alone cannot make ingestion failure a successful cycle.
            with c:c.execute('UPDATE collection_cycles SET outcome=? WHERE cycle_id=?',('interrupted' if isinstance(failure,(KeyboardInterrupt,SystemExit)) else 'failed',key))
            raise
        finally:
            # Match actual capture bytes AND canonical path, never indexing-run attribution.
            binance.request_and_save=original
            cli.DB_PATH,cli.RAW_DIR,cli.loader.DB_PATH,cli.loader.RAW_DIR,binance.RAW_DIR=old
            with c:
                for path,digest in c.execute('SELECT raw_path,sha256 FROM collection_captures WHERE cycle_id=?',(key,)).fetchall():
                    if digest is None:continue
                    absolute=Path(path)
                    stored=absolute.relative_to(PROJECT_ROOT).as_posix() if absolute.is_relative_to(PROJECT_ROOT) else str(absolute)
                    found=c.execute('SELECT id FROM raw_files WHERE file_path=? AND sha256=?',(stored,digest)).fetchone()
                    if found:c.execute('UPDATE collection_captures SET raw_file_id=? WHERE cycle_id=? AND raw_path=?',(found[0],key,path))
            binance.request_and_save=original
            cli.DB_PATH,cli.RAW_DIR,cli.loader.DB_PATH,cli.loader.RAW_DIR,binance.RAW_DIR=old
        return {'cycle_id':key,'outcome':cycles.finish(c,key,clock())}


def journal(db_path,execution_id,scheduled_ms,trigger,now,status='observed'):
    if not db_path.is_file():raise ValueError('Existing migrated DB required')
    with closing(sqlite3.connect(db_path,timeout=.25)) as c:
        with c:
            c.execute('BEGIN IMMEDIATE')
            prior=c.execute('SELECT scheduled_ms,trigger FROM collection_invocations WHERE execution_id=?',(execution_id,)).fetchone()
            if prior and prior!=(scheduled_ms,trigger):raise ValueError('Conflicting invocation identity')
            c.execute('INSERT OR IGNORE INTO collection_invocations VALUES(?,?,?,?,?)',(execution_id,scheduled_ms,trigger,now,status))
            if status!='observed':
                c.execute("UPDATE collection_invocations SET status=? WHERE execution_id=? AND status IN ('observed','lock_busy')",(status,execution_id))


def run(db_path,raw_dir,log_dir,execution_id,scheduled_ms=None,trigger=None,clock=lambda:time_ns()//1000000):
    # A short SQLite ledger transaction precedes flock; never hold it while waiting.
    journal(db_path,execution_id,scheduled_ms,trigger,clock())
    if not _process_lock.acquire(blocking=False):
        journal(db_path,execution_id,scheduled_ms,trigger,clock(),'lock_busy')
        raise RuntimeError('Collector wrapper already active in this process')
    try:
        try:
            result=_run(db_path,raw_dir,log_dir,execution_id,scheduled_ms,trigger,clock)
        except RuntimeError as error:
            if isinstance(error.__cause__,BlockingIOError):
                journal(db_path,execution_id,scheduled_ms,trigger,clock(),'lock_busy')
            raise
        journal(db_path,execution_id,scheduled_ms,trigger,clock(),'cycle_recorded')
        return result
    finally:_process_lock.release()
