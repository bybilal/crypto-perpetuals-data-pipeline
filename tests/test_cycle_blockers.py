import hashlib
import plistlib
import sqlite3
import pytest
from crypto_pipeline import cycle_collector as worker,binance,access_breaker as breaker
from crypto_pipeline.cycle_migration import migrate
from crypto_pipeline.storage.migrations import apply_migrations
from crypto_pipeline.locking import pipeline_lock
from crypto_pipeline.scheduled_identity import adapt

@pytest.fixture
def db(tmp_path):
 p=tmp_path/'db'
 with sqlite3.connect(p) as c:apply_migrations(c);migrate(c)
 return p

def test_lock_busy_durable_then_same_identity_retry(db,tmp_path):
 with pipeline_lock(db):
  with pytest.raises(RuntimeError):worker.run(db,tmp_path/'raw',tmp_path/'logs','same')
 with sqlite3.connect(db) as c:
  assert c.execute('SELECT status FROM collection_invocations').fetchone()[0]=='lock_busy'
  assert c.execute('SELECT COUNT(*) FROM collection_cycles').fetchone()[0]==0
 breaker.save(dict(version=1,suspended=True,reason='451',first_detected_at='2026-11-18T00:00:00Z'))
 assert worker.run(db,tmp_path/'raw',tmp_path/'logs','same')['outcome']=='skipped'
 assert worker.run(db,tmp_path/'raw',tmp_path/'logs','same')['duplicate']
 with sqlite3.connect(db) as c:assert c.execute('SELECT COUNT(*) FROM collection_invocations').fetchone()[0]==1

def test_database_busy_never_dispatches(db,tmp_path,monkeypatch):
 monkeypatch.setattr(worker.cli,'run_pipeline',lambda **kw:pytest.fail('dispatch forbidden'))
 with sqlite3.connect(db) as blocker:
  blocker.execute('BEGIN IMMEDIATE')
  with pytest.raises(sqlite3.OperationalError):worker.run(db,tmp_path/'raw',tmp_path/'logs','busy')
 with sqlite3.connect(db) as c:assert c.execute('SELECT COUNT(*) FROM collection_cycles').fetchone()[0]==0

def test_actual_capture_run_and_observation_links(db,tmp_path,monkeypatch):
 monkeypatch.setattr("crypto_pipeline.gaps.time_ns",lambda:900000*1000000)
 def response(url,prefix):
  p=tmp_path/(prefix+'.json');p.write_text('[]');return [],p
 monkeypatch.setattr(binance,'request_and_save',response)
 def ingest(**kw):
  for s in ('BTCUSDT','1000PEPEUSDT'):
   for d in ('oi','klines'):
    _,p=binance.request_and_save('fixture',s+'_'+d)
    if d=='oi':
     with sqlite3.connect(db) as c:
      c.execute('INSERT INTO raw_files(file_path,sha256,symbol,dataset,interval,retrieved_at_ms,record_count) VALUES(?,?,?,?,?,?,?)',(str(p),hashlib.sha256(p.read_bytes()).hexdigest(),s,d,'5m',600000,1))
      source=c.execute('SELECT last_insert_rowid()').fetchone()[0]
      c.execute('INSERT INTO oi_observations VALUES(?,?,?,?,?,?,?)',(s,300000,300000,'1','2',None,source))
  binance.request_and_save('fixture','exchangeInfo')
 monkeypatch.setattr(worker.cli,'run_pipeline',ingest)
 result=worker.run(db,tmp_path/'raw',tmp_path/'logs','actual')
 with sqlite3.connect(db) as c:
  assert c.execute('SELECT COUNT(*) FROM collection_run_links l JOIN pipeline_runs r USING(run_id) WHERE l.cycle_id=?',(result['cycle_id'],)).fetchone()[0]==1
  assert c.execute('SELECT COUNT(*) FROM collection_captures c JOIN oi_observations o ON o.raw_file_id=c.raw_file_id AND o.symbol=c.symbol').fetchone()[0]==2
  assert c.execute('SELECT COUNT(*) FROM collection_captures WHERE raw_file_id IS NULL').fetchone()[0]==3
  assert not c.execute('PRAGMA foreign_key_check').fetchall()

def test_extension_repeat_and_old_core_preserved(db):
 with sqlite3.connect(db) as c:
  migrate(c);assert c.execute('SELECT version FROM collection_schema_version').fetchone()[0]==2
  assert c.execute('PRAGMA user_version').fetchone()[0]==4

@pytest.fixture
def plist(tmp_path):
 p=tmp_path/'agent.plist';p.write_bytes(plistlib.dumps(dict(Label='com.crypto-pipeline.collector',RunAtLoad=True,StartCalendarInterval=[{'Minute':m} for m in range(1,60,5)])));return p

def test_unknown_manual_and_delayed_scheduling(plist):
 assert adapt(plist,'id',61000,'launchd')['scheduled_ms'] is None
 assert adapt(plist,'id',61000,'manual')['scheduled_ms'] is None
 a=adapt(plist,'first',61000,'launchd',60000)
 b=adapt(plist,'restart',62000,'launchd',60000)
 assert a['execution_id']==b['execution_id'] and a['scheduled_ms']==0 and b['scheduler_delay_ms']==2000
 with pytest.raises(ValueError):adapt(plist,'id',61000,'manual',60000)
 with pytest.raises(ValueError):adapt(plist,'id',61000,'launchd',0)

def test_unexpected_schedule_rejected(plist):
 plist.write_bytes(plistlib.dumps(dict(Label='com.crypto-pipeline.collector',StartInterval=300)))
 with pytest.raises(ValueError):adapt(plist,'id',61000,'launchd')
