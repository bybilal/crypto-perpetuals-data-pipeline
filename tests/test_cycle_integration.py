import sqlite3
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
import pytest
from crypto_pipeline import cycles,cycle_collector as worker,access_breaker as breaker,binance
from crypto_pipeline.cycle_migration import migrate
from crypto_pipeline.storage.migrations import apply_migrations

@pytest.fixture
def db(tmp_path):
 p=tmp_path/'db'
 with sqlite3.connect(p) as c:
  apply_migrations(c);c.execute("INSERT INTO pipeline_runs VALUES ('old',1,2,'online',NULL,'succeeded',NULL)");c.commit();migrate(c)
 return p

def test_migration_preserves_and_rollback(tmp_path):
 p=tmp_path/'db'
 with sqlite3.connect(p) as c:
  apply_migrations(c);c.execute("INSERT INTO pipeline_runs VALUES ('old',1,2,'online',NULL,'succeeded',NULL)");c.commit()
  migrate(c,p);migrate(c,p)
  assert c.execute('PRAGMA user_version').fetchone()[0]==4
  assert c.execute('SELECT run_id FROM pipeline_runs').fetchall()==[('old',)]
 backup=next((tmp_path/'backups').glob('*.sqlite3'))
 with sqlite3.connect(backup) as c:
  assert not c.execute("SELECT 1 FROM sqlite_master WHERE name='collection_cycles'").fetchone()
  assert c.execute('SELECT run_id FROM pipeline_runs').fetchone()[0]=='old'

def test_concurrent_claim(db):
 def claim(_):
  with sqlite3.connect(db) as c:return cycles.begin(c,'same',1,[('BTCUSDT','oi')],'allowed')[1]
 with ThreadPoolExecutor(2) as pool:assert sorted(pool.map(claim,range(2)))==[False,True]
 with sqlite3.connect(db) as c:
  with pytest.raises(ValueError):cycles.begin(c,'same',1,[('BTCUSDT','klines')],'allowed')

def test_suspended_and_duplicate(db,tmp_path,monkeypatch):
 breaker.save(dict(version=1,suspended=True,reason='HTTP451',first_detected_at='2026-11-17T22:41:05Z'))
 monkeypatch.setattr(worker.cli,'run_pipeline',lambda **kw:pytest.fail('must not dispatch'))
 assert worker.run(db,tmp_path/'raw',tmp_path/'logs','id')['outcome']=='skipped'
 assert worker.run(db,tmp_path/'raw',tmp_path/'logs','id')['duplicate']
 with pytest.raises(ValueError):worker.run(db,tmp_path/'raw',tmp_path/'logs','id',scheduled_ms=300000)

def test_skip_persistence_failure_does_not_dispatch(db,tmp_path,monkeypatch):
 monkeypatch.setattr(worker.cycles,'begin',lambda *a,**k:(_ for _ in ()).throw(sqlite3.OperationalError('disk full')))
 monkeypatch.setattr(worker.cli,'run_pipeline',lambda **kw:pytest.fail('must not dispatch'))
 with pytest.raises(sqlite3.OperationalError):worker.run(db,tmp_path/'raw',tmp_path/'logs','id')

@pytest.mark.parametrize('code',[451,429])
def test_actual_request_failure(db,tmp_path,monkeypatch,code):
 def denied(url,**kw):raise HTTPError(url,code,'denied',{},None)
 monkeypatch.setattr(binance,'urlopen',denied)
 with pytest.raises(Exception):worker.run(db,tmp_path/'raw',tmp_path/'logs','id')
 with sqlite3.connect(db) as c:
  assert c.execute('SELECT outcome FROM collection_cycles').fetchone()[0]=='failed'
  assert c.execute('SELECT http_status FROM collection_responses LIMIT 1').fetchone()[0]==code
 assert breaker.read()['suspended'] and breaker.read()['http_status']==code

def test_normal_wrapper_and_provider_evidence(db,tmp_path,monkeypatch):
 def response(url,prefix):return [],tmp_path/(prefix+'.json')
 monkeypatch.setattr(binance,'request_and_save',response)
 def ingestion(**kw):
  for s in ('BTCUSDT','1000PEPEUSDT'):
   for d in ('oi','klines'):binance.request_and_save('fixture',s+'_'+d)
  binance.request_and_save('fixture','exchangeInfo')
 monkeypatch.setattr(worker.cli,'run_pipeline',ingestion)
 assert worker.run(db,tmp_path/'raw',tmp_path/'logs','id')['outcome']=='succeeded'
 with sqlite3.connect(db) as c:
  assert c.execute('SELECT COUNT(*) FROM collection_responses').fetchone()[0]==5
  assert not c.execute('PRAGMA foreign_key_check').fetchall()

@pytest.mark.parametrize('failure',[TimeoutError('fixture'),KeyboardInterrupt()])
def test_interrupted_or_transient_cycle(db,tmp_path,monkeypatch,failure):
 def stop(**kw):raise failure
 monkeypatch.setattr(worker.cli,'run_pipeline',stop)
 with pytest.raises(type(failure)):worker.run(db,tmp_path/'raw',tmp_path/'logs','id')
 with sqlite3.connect(db) as c:
  assert c.execute('SELECT outcome FROM collection_cycles').fetchone()[0]==('interrupted' if isinstance(failure,KeyboardInterrupt) else 'failed')
 assert binance.request_and_save is not None

def test_process_single_flight(db,tmp_path):
 worker._process_lock.acquire()
 try:
  with pytest.raises(RuntimeError):worker.run(db,tmp_path/'raw',tmp_path/'logs','id')
 finally:worker._process_lock.release()

def test_migration_ddl_failure_rolls_back(tmp_path):
 with sqlite3.connect(tmp_path/'db') as c:
  apply_migrations(c)
  c.execute('CREATE TABLE collection_tasks(existing TEXT)');c.commit()
  before={r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
  with pytest.raises(sqlite3.OperationalError):migrate(c)
  assert before=={r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
  assert c.execute('PRAGMA user_version').fetchone()[0]==4
