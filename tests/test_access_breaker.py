import json
import multiprocessing
import subprocess
import sys
from urllib.error import HTTPError
import pytest
from crypto_pipeline import access_breaker as b,binance,catchup,cli
from crypto_pipeline.events import logging_run

def trip():
 def denied(*args):raise HTTPError('https://fapi.binance.com/test',451,'restricted',{},None)
 with pytest.raises(HTTPError):b.request(denied,'https://fapi.binance.com/test?symbol=BTCUSDT','BTCUSDT_oi')

def test_persistence_clear_and_history(tmp_path):
 with logging_run(tmp_path/'logs') as run:trip()
 state=b.read();assert state['suspended'] and state['first_run_id']==run
 code='from crypto_pipeline import access_breaker as b; from pathlib import Path; b.STATE_PATH=Path('+repr(str(b.STATE_PATH))+'); b.check()'
 result=subprocess.run([sys.executable,'-c',code],capture_output=True,text=True)
 assert result.returncode and 'Suspended' in result.stderr
 with pytest.raises(ValueError):b.clear(False)
 with logging_run(tmp_path/'logs'):b.clear(True)
 b.check()
 assert b.read()['first_detected_at']==state['first_detected_at']
 events=[json.loads(line) for p in (tmp_path/'logs').glob('*.jsonl') for line in p.read_text().splitlines()]
 assert any(r.get('http_status')==451 for r in events)
 assert any(r['event']=='cleared' for r in events)

def test_workers_skip_without_database_or_http(tmp_path,monkeypatch):
 trip()
 def forbidden(*args,**kwargs):raise AssertionError('Provider request forbidden')
 monkeypatch.setattr(binance,'urlopen',forbidden)
 for _ in range(2):
  assert catchup.run(tmp_path/'absent.db',tmp_path/'logs',execute=True)==0
 monkeypatch.setattr(sys,'argv',['pipeline','--db-path',str(tmp_path/'absent.db'),'--raw-dir',str(tmp_path/'raw'),'--log-dir',str(tmp_path/'logs')])
 assert cli.main()==0
 assert not (tmp_path/'absent.db').exists()

def test_corrupt_state_fails_closed():
 b.STATE_PATH.write_text('broken')
 with pytest.raises(b.Suspended):b.check()

def _compete(path,queue):
 from pathlib import Path
 b.STATE_PATH=Path(path)
 def denied(*args):
  queue.put('request')
  raise HTTPError('https://fapi.binance.com/test',451,'restricted',{},None)
 try:b.request(denied,'https://fapi.binance.com/test','BTCUSDT_oi')
 except (HTTPError,b.Suspended):pass

def test_competing_processes_only_one_request():
 ctx=multiprocessing.get_context('fork');queue=ctx.Queue()
 processes=[ctx.Process(target=_compete,args=(str(b.STATE_PATH),queue)) for _ in range(3)]
 for p in processes:p.start()
 for p in processes:p.join(10);assert p.exitcode==0
 assert queue.get(timeout=1)=='request'
 from queue import Empty
 with pytest.raises(Empty):queue.get(timeout=.1)
 assert b.read()['suspended']

def test_persistence_failure_aborts_remaining_requests(monkeypatch,tmp_path):
 calls=[]
 def denied(*args,**kwargs):
  calls.append(1);raise HTTPError('https://fapi.binance.com',451,'restricted',{},None)
 def disk_full(*args):raise OSError('disk full')
 monkeypatch.setattr(binance,'urlopen',denied)
 monkeypatch.setattr(binance,'RAW_DIR',tmp_path)
 monkeypatch.setattr(b,'save',disk_full)
 with pytest.raises(RuntimeError,match='persistence failed'):binance.fetch_market_data()
 assert len(calls)==1
