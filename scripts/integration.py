"""Live integration fixture: requires the complete Compose stack.

Run inside the sinks container. Uses isolated replay topics and never resets data.
"""
import json
import os
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import requests
from confluent_kafka.admin import AdminClient, NewTopic

from market.common import now_ms, producer, publish, query, redis_client, sql_literal
from market.flink import REST, submit


def wait_for(fn, description, seconds=150):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        value=fn()
        if value:
            return value
        time.sleep(2)
    raise AssertionError('Timed out: '+description)


def main():
    run='test-'+uuid.uuid4().hex[:10]
    prefix='market.replay.'+run
    admin=AdminClient({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','localhost:19092')})
    for f in admin.create_topics([NewTopic(prefix+'.'+k,1,1) for k in
                                  ('raw','normalized','indicators','quality','alerts')]).values():
        f.result(30)
    submit('replay',replay_run_id=run)
    base=(now_ms()//60000-10)*60000
    common=dict(schema_version=1,instrument='TEST',currency='USD',source='integration',
                mode='replay',run_id=run,ingested_ms=now_ms(),published_ms=now_ms(),feed_delay='synthetic')
    rows=[dict(common,event_id=f'{run}-{i}',event_type='trade',event_ms=base+i*1000,
               price=price,quantity=quantity,bid=None,ask=None)
          for i,(price,quantity) in enumerate([(100,10000),(104,10000),(99,10000),(102,10000)])]
    rows.append(dict(common,event_id=run+'-quote',event_type='quote',event_ms=base+5000,
                     price=None,quantity=None,bid=99,ask=101))
    crossed=dict(rows[-1],event_id=run+'-crossed',bid=102,ask=100)
    p=producer()
    started=time.monotonic()
    try:
        for event in [rows[0],rows[0],*rows[1:],crossed]:
            publish(p,prefix+'.raw',event)
        for symbol, offsets in [('SPARSE1',[(120000,201.0)]),('SPARSE2',[(61000,303.0),(60000,302.0)])]:
            for index,(offset,price) in enumerate(offsets):
                publish(p,prefix+'.raw',dict(rows[0],instrument=symbol,event_id=run+symbol+str(index),event_ms=base+offset,price=price,quantity=1))
        publish(p,prefix+'.raw',dict(rows[-1],event_id=run+'-end',instrument='__watermark__',event_ms=base+360000))
        where='run_id='+sql_literal(run)+" AND instrument='TEST'"
        candles=wait_for(lambda: query(f"SELECT * FROM indicators WHERE {where} AND indicator_type='ohlc'"),'candle')
        candle=candles[0]
        expected={'open_price':100,'high':104,'low':99,'close_price':102,'volume':40000,'trade_count':4,'change_pct':2}
        for k,v in expected.items():
            assert abs(candle[k]-v)<1e-6,(k,candle[k],v)
        for symbol,expected_open,expected_close in [('SPARSE1',201,201),('SPARSE2',302,303)]:
            sparse=wait_for(lambda: query(f"SELECT * FROM indicators WHERE run_id={sql_literal(run)} AND instrument={sql_literal(symbol)} AND indicator_type='ohlc'"),'sparse multi-symbol candle')[0]
            assert sparse['open_price']==expected_open and sparse['close_price']==expected_close,sparse
        count=query(f'SELECT count() AS n FROM market_events WHERE {where}')[0]['n']
        assert count==5,('deduplication or quote handling failed',count)
        alerts=wait_for(lambda: query(f"SELECT * FROM alert_events WHERE {where} AND status='processed'"),'alerts')
        wait_for(lambda: len(query(f"SELECT * FROM alert_events WHERE {where} AND status='processed'"))>=3,'all alert rules')
        alerts=query(f"SELECT * FROM alert_events WHERE {where} AND status='processed'")
        assert {'price-change-v1','volume-v1','spread-v1'} <= {a['rule_id'] for a in alerts}
        quality=wait_for(lambda: query(f'SELECT * FROM quality_events WHERE {where}'),'crossed quote')
        assert any(x['reason']=='crossed_quote' for x in quality)
        # Publish after the watermark has advanced to prove the late-event policy.
        late=dict(rows[0],event_id=run+'-late')
        publish(p,prefix+'.raw',late)
        wait_for(lambda: query(f"SELECT * FROM quality_events WHERE {where} AND reason='late_event'"),'late-event routing')
        # Repeated consumer delivery must keep one logical status row.
        from market.storage import handle_alert
        payload={k:v for k,v in alerts[0].items() if k not in ('ts','status','handled_ms')}
        handle_alert(json.dumps(payload))
        time.sleep(2)
        assert query(f"SELECT count() AS n FROM alert_events WHERE {where} AND status='processed'")[0]['n']==len(alerts)
        result=dict(status='passed',run_id=run,expected_candle=expected,normalized_events=count,sparse_symbols_verified=2,
                    rules=sorted({a['rule_id'] for a in alerts}),seconds=time.monotonic()-started)
        Path('artifacts').mkdir(exist_ok=True)
        Path('artifacts/integration.json').write_text(json.dumps(result,indent=2))
        print(json.dumps(result,indent=2))
    finally:
        jobs=requests.get(REST+'/jobs/overview',timeout=10).json()['jobs']
        for j in jobs:
            if j['name']=='market-replay-'+run+'-analytics' and j['state']=='RUNNING':
                requests.patch(REST+'/jobs/'+j['jid'],params={'mode':'cancel'},timeout=15).raise_for_status()


if __name__=='__main__':
    main()
