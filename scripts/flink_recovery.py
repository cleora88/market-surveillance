"""Verify checkpoint recovery after restarting only the project TaskManager."""
import json
import subprocess
import time
from pathlib import Path

import requests

ROOT=Path(__file__).resolve().parents[1]
REST='http://127.0.0.1:8081'


def get(path):
    response=requests.get(REST+path,timeout=10)
    response.raise_for_status()
    return response.json()


def records():
    response=requests.get('http://127.0.0.1:9000/exec',params={'query':'SELECT count() AS n FROM market_events'},timeout=15)
    response.raise_for_status()
    return response.json()['dataset'][0][0]


def main():
    jobs=get('/jobs/overview')['jobs']
    job=next(j for j in jobs if j['name']=='market-live-analytics' and j['state']=='RUNNING')
    jid=job['jid']
    before=get('/jobs/'+jid+'/checkpoints')
    assert before['counts']['completed']>0,'Wait for the first completed checkpoint'
    checkpoint=before['latest']['completed']['id']
    count_before=records()
    subprocess.run(['docker','compose','restart','taskmanager'],cwd=ROOT,check=True,capture_output=True,text=True)
    deadline=time.monotonic()+180
    restored=None
    while time.monotonic()<deadline:
        state=get('/jobs/'+jid)['state']
        after=get('/jobs/'+jid+'/checkpoints')
        restored=after.get('latest',{}).get('restored')
        if state=='RUNNING' and restored and restored['id']>=checkpoint and records()>count_before:
            break
        time.sleep(2)
    else:
        raise AssertionError('Flink did not restore a completed checkpoint and resume storage')
    result=dict(status='passed',job_id=jid,same_job=True,checkpoint_before=checkpoint,
                restored_checkpoint=restored['id'],records_before=count_before,records_after=records())
    (ROOT/'artifacts/flink-recovery.json').write_text(json.dumps(result,indent=2))
    print(json.dumps(result,indent=2))


if __name__=='__main__':
    main()
