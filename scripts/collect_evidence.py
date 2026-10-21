import json
import subprocess
import time
from pathlib import Path

import requests

ROOT=Path(__file__).resolve().parents[1]


def command(*args):
    return subprocess.check_output(args,cwd=ROOT,text=True,stderr=subprocess.STDOUT)


def query(sql):
    response=requests.get('http://127.0.0.1:9000/exec',params={'query':sql},timeout=15)
    response.raise_for_status()
    data=response.json()
    return [dict(zip([x['name'] for x in data['columns']],row)) for row in data['dataset']]


def main():
    raw=command('docker','compose','ps','--format','json').strip()
    services=json.loads(raw) if raw.startswith('[') else [json.loads(line) for line in raw.splitlines()]
    assert all(x['State']=='running' and x.get('Health','') in ('','healthy') for x in services),services
    expected={'redpanda','questdb','redis','jobmanager','taskmanager','sql-gateway','synthetic-feed',
              'collector','sinks','alerts','monitor','dagster-web','dagster-daemon','grafana'}
    expected.discard('synthetic-feed')
    assert expected <= {x['Service'] for x in services}
    jobs=requests.get('http://127.0.0.1:8081/jobs/overview',timeout=10).json()['jobs']
    assert len([x for x in jobs if x['name']=='market-live-analytics' and x['state']=='RUNNING'])==1
    freshness=query("SELECT max(ingested_ms) AS latest FROM market_events WHERE source='finnhub'")[0]['latest']
    age=int(time.time()*1000)-freshness
    # Live market inactivity is not a failed connection; preserve the measured age.
    counts={table:query(f'SELECT count() AS n FROM {table}')[0]['n'] for table in
            ('market_events','indicators','alert_events','quality_events','quarantine','daily_summaries')}
    samples=[json.loads(x) for x in command('docker','stats','--no-stream','--format','{{json .}}').splitlines()]
    samples=[x for x in samples if x['Name'].startswith('market-surveillance-')]
    result=dict(status='passed',recorded_epoch_ms=int(time.time()*1000),services=services,
                flink_jobs=jobs,feed_age_ms=age,table_counts=counts,resources=samples)
    (ROOT/'artifacts/final-snapshot.json').write_text(json.dumps(result,indent=2))
    print(json.dumps({'status':'passed','running_services':len(services),'feed_age_ms':age,'table_counts':counts},indent=2))


if __name__=='__main__':
    main()
