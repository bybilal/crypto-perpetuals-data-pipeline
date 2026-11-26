"""Lifecycle persistence primitives, not yet connected to the production collector.

Explicit initialization is for isolated databases only until migration integration
is reviewed. No clock, network, scheduler, breaker mutation or implicit migration.
"""
import hashlib

SCHEMA = '''
CREATE TABLE collection_cycles(
 cycle_id TEXT PRIMARY KEY, scheduled_ms INTEGER, execution_id TEXT NOT NULL UNIQUE,
 trigger TEXT, started_ms INTEGER NOT NULL, ended_ms INTEGER,
 gate TEXT NOT NULL CHECK(gate IN ('allowed','suspended','unknown')),
 breaker_event_ref TEXT, provider_response_ref TEXT,
 outcome TEXT NOT NULL CHECK(outcome IN ('running','succeeded','failed','skipped','interrupted')));
CREATE TABLE collection_tasks(
 cycle_id TEXT NOT NULL REFERENCES collection_cycles(cycle_id),
 symbol TEXT NOT NULL, dataset TEXT NOT NULL CHECK(dataset IN ('oi','klines','metadata')),
 outcome TEXT NOT NULL CHECK(outcome IN ('planned','requested','succeeded','failed','skipped','interrupted')),
 error_category TEXT, PRIMARY KEY(cycle_id,symbol,dataset));
'''

def initialize(c):
    if c.in_transaction:raise ValueError('Initialization requires an idle connection')
    try:c.executescript('BEGIN IMMEDIATE;'+SCHEMA+'COMMIT;')
    except Exception:
        c.rollback();raise

def begin(c, execution_id, started_ms, tasks, gate, scheduled_ms=None, trigger=None,
          breaker_event_ref=None, provider_response_ref=None):
    """Idempotent invocation identity; unknown scheduled boundaries remain NULL."""
    if not isinstance(execution_id,str) or not execution_id:raise ValueError('Execution identity required')
    if gate not in ('allowed','suspended','unknown'):raise ValueError('Invalid gate')
    if scheduled_ms is not None and (scheduled_ms<0 or scheduled_ms%300000):raise ValueError('UTC five-minute boundary required')
    tasks=sorted(set(tasks))
    if not tasks or len(tasks)>1000:raise ValueError('Bounded nonempty task plan required')
    cycle_id=hashlib.sha256(execution_id.encode()).hexdigest()
    if c.in_transaction:raise ValueError('Claim requires idle transaction')
    with c:
        c.execute('BEGIN IMMEDIATE')
        existing=c.execute('SELECT scheduled_ms,trigger,gate,breaker_event_ref,provider_response_ref FROM collection_cycles WHERE cycle_id=?',(cycle_id,)).fetchone()
        if existing:
            old_tasks=c.execute('SELECT symbol,dataset FROM collection_tasks WHERE cycle_id=? ORDER BY symbol,dataset',(cycle_id,)).fetchall()
            if tuple(existing)!=(scheduled_ms,trigger,gate,breaker_event_ref,provider_response_ref) or old_tasks!=tasks:
                raise ValueError('Conflicting duplicate invocation')
            return cycle_id,False
        blocked=gate!='allowed'
        c.execute('INSERT INTO collection_cycles VALUES (?,?,?,?,?,?,?,?,?,?)',
            (cycle_id,scheduled_ms,execution_id,trigger,started_ms,started_ms if blocked else None,
             gate,breaker_event_ref,provider_response_ref,'skipped' if blocked else 'running'))
        c.executemany('INSERT INTO collection_tasks VALUES (?,?,?,?,?)',
            [(cycle_id,s,d,'skipped' if blocked else 'planned',None) for s,d in tasks])
    return cycle_id,True

def transition(c,cycle_id,symbol,dataset,outcome,error_category=None):
    allowed={'skipped':('planned',),'requested':('planned',),'succeeded':('requested',),'failed':('requested',),'interrupted':('planned','requested')}
    if outcome not in allowed:raise ValueError('Invalid transition')
    with c:
        c.execute('BEGIN IMMEDIATE')
        row=c.execute('SELECT outcome FROM collection_tasks WHERE cycle_id=? AND symbol=? AND dataset=?',(cycle_id,symbol,dataset)).fetchone()
        if not row:raise ValueError('Task missing')
        if row[0]==outcome:return False
        if row[0] not in allowed[outcome]:raise ValueError('Terminal or invalid task transition')
        c.execute('UPDATE collection_tasks SET outcome=?,error_category=? WHERE cycle_id=? AND symbol=? AND dataset=?',
                  (outcome,error_category,cycle_id,symbol,dataset))
    return True

def finish(c,cycle_id,ended_ms):
    with c:
        c.execute('BEGIN IMMEDIATE')
        row=c.execute('SELECT outcome,started_ms FROM collection_cycles WHERE cycle_id=?',(cycle_id,)).fetchone()
        if not row:raise ValueError('Cycle missing')
        if row[0]!='running':return row[0]
        if ended_ms<row[1]:raise ValueError('End precedes start')
        counts=dict(c.execute('SELECT outcome,COUNT(*) FROM collection_tasks WHERE cycle_id=? GROUP BY outcome',(cycle_id,)))
        if counts.get('planned') or counts.get('requested'):raise ValueError('Unfinished tasks require explicit interruption evidence')
        outcome='interrupted' if counts.get('interrupted') else 'failed' if counts.get('failed') else 'succeeded'
        c.execute('UPDATE collection_cycles SET outcome=?,ended_ms=? WHERE cycle_id=?',(outcome,ended_ms,cycle_id))
    return outcome
