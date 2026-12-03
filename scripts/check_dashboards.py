"""Ask Grafana to execute every provisioned dashboard SQL target."""
import json
import os
import sys
import time
from pathlib import Path

import requests

ROOT=Path(__file__).resolve().parents[1]


def main():
    base=os.getenv('GRAFANA_URL','http://grafana:3000')
    session=requests.Session()
    session.auth=('admin',os.getenv('GRAFANA_ADMIN_PASSWORD','market-demo-change-me'))
    results=[]
    for path in (ROOT/'infra/grafana/dashboards').glob('*.json'):
        dashboard=json.loads(path.read_text())
        for panel in dashboard['panels']:
            for target in panel.get('targets',[]):
                sql=target['rawSql'].replace('${mode:sqlstring}',"'live'").replace('${symbol:sqlstring}',"'AAPL'").replace('${run:regex}','.*').replace('${alert:regex}','.*')
                body={'from':str(int(time.time()*1000)-1800000),'to':str(int(time.time()*1000)),
                      'queries':[{**target,'rawSql':sql,'intervalMs':1000,'maxDataPoints':1000}]}
                response=session.post(base+'/api/ds/query',json=body,timeout=30)
                data=response.json()
                errors=[v.get('error') for v in data.get('results',{}).values() if v.get('error')]
                result={'dashboard':path.stem,'panel':panel['title'],'status':response.status_code,'errors':errors}
                results.append(result)
                print(result)
                assert response.ok and not errors,result
    (ROOT/'artifacts').mkdir(exist_ok=True)
    (ROOT/'artifacts/dashboard-check.json').write_text(json.dumps(results,indent=2))


if __name__=='__main__':
    main()
