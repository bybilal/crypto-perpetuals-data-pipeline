from urllib.error import HTTPError
import pytest
from crypto_pipeline import regular_control as control,access_breaker as breaker

@pytest.fixture(autouse=True)
def private_state(tmp_path,monkeypatch):
    monkeypatch.setattr(breaker, "STATE_PATH", tmp_path/"test-breaker.json")
    assert breaker.STATE_PATH.parent == tmp_path

def test_pause_resume_no_provider_clearance():
    breaker.save(dict(version=1,suspended=False,cleared_run_id='record'))
    assert control.control('pause')['reason']=='Operator paused'
    assert control.control('status')['operator_paused']
    assert control.control('resume')['reason'] is None
    breaker.save(dict(version=1,suspended=True,reason='blocked',first_detected_at='event'))
    with pytest.raises(ValueError): control.control('resume')
    assert breaker.read()['suspended']

@pytest.mark.parametrize('code',[401,403,418,429,451])
def test_latched_access_responses(code):
    def fail(*args):raise HTTPError('https://test.invalid',code,'test',{},None)
    with pytest.raises(HTTPError):breaker.request(fail,'https://test.invalid','BTCUSDT_oi')
    assert breaker.read()['http_status']==code
    with pytest.raises(breaker.Suspended):breaker.request(fail,'https://test.invalid','BTCUSDT_oi')
