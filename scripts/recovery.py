"""Non-destructive persistence/recovery check, run on the host with Docker Compose.

Only this project's containers are restarted. Run after integration passes.
"""
import json
import subprocess
import time
import uuid
from pathlib import Path


ROOT=Path(__file__).resolve().parents[1]


def compose(*args):
    return subprocess.check_output(['docker','compose',*args],cwd=ROOT,text=True,stderr=subprocess.STDOUT)


def inside(code):
    result=compose('exec','-T','sinks','python','-c',code)
    return json.loads(result.strip().splitlines()[-1])


def main():
    before=inside("import json; from market.common import query,redis_client; "
                  "print(json.dumps({'n':query(\"SELECT count() AS n FROM market_events\")[0]['n'],"
                  "'feed_run':redis_client().hget('health:collector','run_id')}))")
    assert before['n']>0
    run='recovery-'+uuid.uuid4().hex[:10]
    compose('stop','alerts')
    try:
        injected=inside("import json; from market.common import redis_client,now_ms; "
            "r=redis_client(); e=dict(alert_id='"+run+"',instrument='RECOVERYTEST',mode='synthetic',"
            "run_id='"+run+"',source='recovery-test',event_ms=now_ms(),created_ms=now_ms(),"
            "rule_id='recovery-test',severity='warning',observed_value=2,threshold_value=1,reference_value=100); "
            "r.xadd('alerts:live',{'payload':json.dumps(e)}); "
            "r.xreadgroup('persist','crashed-test-worker',{'alerts:live':'>'},count=10000); "
            "print(json.dumps({'pending':r.xpending('alerts:live','persist')['pending']}))")
        assert injected['pending']>0
        compose('restart','questdb','redis')
        deadline=time.monotonic()+120
        after=None
        while time.monotonic()<deadline:
            try:
                after=inside("import json; from market.common import query,redis_client; "
                    "print(json.dumps({'n':query(\"SELECT count() AS n FROM market_events\")[0]['n'],"
                    "'pending':redis_client().xpending('alerts:live','persist')['pending']}))")
                if after['n']>=before['n']:
                    break
            except (subprocess.CalledProcessError,json.JSONDecodeError):
                pass
            time.sleep(3)
        assert after and after['n']>=before['n'],(before,after)
        assert after['pending']>0,'Pending Redis state was lost across restart'
    finally:
        compose('start','alerts')
    deadline=time.monotonic()+120
    recovered=False
    while time.monotonic()<deadline:
        try:
            records=inside("import json; from market.common import query; print(json.dumps(query(\""
                "SELECT count() AS n FROM alert_events WHERE alert_id='"+run+"' AND status='processed'\")[0]))")
            if records['n']==1:
                recovered=True
                break
        except (subprocess.CalledProcessError,json.JSONDecodeError):
            pass
        time.sleep(3)
    assert recovered,'Pending alert was not recovered and persisted'
    current_feed=inside("import json; from market.common import redis_client; "
                       "print(json.dumps({'run':redis_client().hget('health:collector','run_id')}))")
    assert before['feed_run'] and current_feed['run']==before['feed_run'],'Collector session changed during storage recovery'
    pending=compose('exec','-T','redis','redis-cli','XPENDING','alerts:live','persist').strip()
    result={'status':'passed','scope':'QuestDB/Redis/alert-consumer ordinary restart',
            'before_records':before['n'],'after_records':after['n'],
            'pending_survived_restart':after['pending'],'recovered_alert_id':run,
            'collector_run_preserved':current_feed['run']==before['feed_run'],
            'pending_output':pending}
    (ROOT/'artifacts').mkdir(exist_ok=True)
    (ROOT/'artifacts/recovery.json').write_text(json.dumps(result,indent=2))
    print(json.dumps(result,indent=2))


if __name__=='__main__':
    main()
