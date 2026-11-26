import sqlite3
import pytest
from crypto_pipeline.cycles import initialize,begin,transition,finish

@pytest.fixture
def c(tmp_path):
    c=sqlite3.connect(tmp_path/'fixture.db');c.execute('PRAGMA foreign_keys=ON');initialize(c)
    yield c
    c.close()

@pytest.mark.parametrize('size',[2,20,80])
def test_unique_plan_and_duplicate(c,size):
    tasks=[(str(i),d) for i in range(size) for d in ('oi','klines')]
    key,new=begin(c,'execution',300001,tasks,'allowed',300000)
    assert new and begin(c,'execution',300001,tasks,'allowed',300000)==(key,False)
    assert c.execute('SELECT COUNT(*) FROM collection_tasks').fetchone()[0]==size*2
    for symbol,dataset in tasks:
        transition(c,key,symbol,dataset,'requested');transition(c,key,symbol,dataset,'succeeded')
    assert finish(c,key,400000)=='succeeded'
    assert c.execute('PRAGMA quick_check').fetchone()[0]=='ok'
    assert not c.execute('PRAGMA foreign_key_check').fetchall()

@pytest.mark.parametrize('gate',['suspended','unknown'])
def test_skipped_is_not_ingestion(c,gate):
    key,_=begin(c,'e',1,[('BTCUSDT','oi')],gate,breaker_event_ref='saved451')
    assert finish(c,key,2)=='skipped'
    with pytest.raises(ValueError):transition(c,key,'BTCUSDT','oi','requested')
    assert c.execute('SELECT scheduled_ms FROM collection_cycles').fetchone()[0] is None

@pytest.mark.parametrize('category',['http429','timeout','http451'])
def test_failure_category(c,category):
    key,_=begin(c,'e',1,[('BTCUSDT','oi')],'allowed')
    transition(c,key,'BTCUSDT','oi','requested');transition(c,key,'BTCUSDT','oi','failed',category)
    assert finish(c,key,2)=='failed'

def test_interruption_requires_evidence(c):
    key,_=begin(c,'e',1,[('BTCUSDT','oi')],'allowed')
    with pytest.raises(ValueError):finish(c,key,2)
    transition(c,key,'BTCUSDT','oi','interrupted')
    assert finish(c,key,2)=='interrupted'

def test_missing_execution_is_not_created(c):
    assert c.execute('SELECT COUNT(*) FROM collection_cycles').fetchone()[0]==0
    with pytest.raises(ValueError):begin(c,'e',1,[('BTCUSDT','oi')],'allowed',1)
