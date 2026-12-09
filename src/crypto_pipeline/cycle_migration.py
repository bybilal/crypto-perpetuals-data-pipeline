"""Explicit versioned lifecycle extension; core schema remains v4."""
from .cycles import SCHEMA
from .storage.migrations import backup_database

def migrate(c,path=None):
    if c.in_transaction:raise ValueError('Idle connection required')
    if c.execute('PRAGMA user_version').fetchone()[0]!=4:raise ValueError('Core schema v4 required')
    exists=c.execute("SELECT 1 FROM sqlite_master WHERE name='collection_schema_version'").fetchone()
    if exists:
        if c.execute('SELECT version FROM collection_schema_version').fetchall()not in ([(1,)],[(2,)]):raise ValueError('Unknown lifecycle version')
        upgrade(c,path)
        return
    if path is not None:backup_database(path)
    try:
        c.executescript('BEGIN IMMEDIATE;'+SCHEMA+'''CREATE TABLE collection_schema_version(version INTEGER PRIMARY KEY CHECK(version=1));
        INSERT INTO collection_schema_version VALUES(1);
        CREATE TABLE collection_responses(cycle_id TEXT REFERENCES collection_cycles(cycle_id),symbol TEXT,dataset TEXT,observed_ms INTEGER NOT NULL,outcome TEXT NOT NULL,http_status INTEGER,raw_path TEXT);
        COMMIT;''')
    except Exception:
        c.rollback();raise
    upgrade(c,None)


def upgrade(c,path=None):
    if c.execute('SELECT version FROM collection_schema_version').fetchone()[0]==2:return
    if path is not None:backup_database(path)
    try:
        c.executescript('BEGIN IMMEDIATE;\nCREATE TABLE collection_invocations(execution_id TEXT PRIMARY KEY,scheduled_ms INTEGER,trigger TEXT,observed_ms INTEGER NOT NULL,status TEXT NOT NULL);\nCREATE TABLE collection_run_links(cycle_id TEXT NOT NULL REFERENCES collection_cycles(cycle_id),run_id TEXT NOT NULL REFERENCES pipeline_runs(run_id),PRIMARY KEY(cycle_id,run_id));\nCREATE TABLE collection_captures(cycle_id TEXT NOT NULL REFERENCES collection_cycles(cycle_id),symbol TEXT,dataset TEXT,raw_path TEXT NOT NULL,sha256 TEXT,observed_ms INTEGER NOT NULL,raw_file_id INTEGER REFERENCES raw_files(id),PRIMARY KEY(cycle_id,raw_path));\nDROP TABLE collection_schema_version;\nCREATE TABLE collection_schema_version(version INTEGER PRIMARY KEY CHECK(version=2));\nINSERT INTO collection_schema_version VALUES(2);\nCOMMIT;')
    except Exception:
        c.rollback();raise

if __name__=='__main__':
    import argparse,sqlite3
    from pathlib import Path
    from .locking import pipeline_lock
    p=argparse.ArgumentParser(description='Explicit lifecycle extension migration with backup; separate deployment approval required')
    p.add_argument('database',type=Path);a=p.parse_args()
    if not a.database.is_file():p.error('Existing core-v4 database required')
    with pipeline_lock(a.database),sqlite3.connect(a.database) as c:
        migrate(c,a.database)
        print('core',c.execute('PRAGMA user_version').fetchone()[0],'extension',c.execute('SELECT version FROM collection_schema_version').fetchone()[0])
        print('integrity',c.execute('PRAGMA integrity_check').fetchone()[0],'foreign_key_violations',len(c.execute('PRAGMA foreign_key_check').fetchall()))
