"""New analytics checks on isolated replay topics, never the live stock stream."""
import json,sys,time,uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import requests
from confluent_kafka.admin import AdminClient,NewTopic
from market.common import now_ms,producer,publish,query,sql_literal
from market.flink import submit,REST
from scripts.integration import wait_for

def main():
 run='features-'+uuid.uuid4().hex[:10]; prefix='market.replay.'+run
 admin=AdminClient({'bootstrap.servers':__import__('os').getenv('KAFKA_BOOTSTRAP','localhost:19092')})
 for f in admin.create_topics([NewTopic(prefix+'.'+k,1,1) for k in ('raw','normalized','indicators','quality','alerts')]).values():f.result(30)
 submit('replay',replay_run_id=run);p=producer();base=(now_ms()//60000-20)*60000
 def event(symbol,minute,index,price,quantity):
  return dict(schema_version=1,instrument=symbol,event_id=run+symbol+str(minute)+str(index),event_type='trade',event_ms=base+minute*60000+index*1000,price=price,quantity=quantity,currency='USD',source='enhancement-test',mode='replay',run_id=run,ingested_ms=now_ms(),published_ms=now_ms(),feed_delay='synthetic',bid=None,ask=None)
 try:
  for minute in range(7):
   for symbol,qty in ([('REL_A',[10,20,30,100][minute]),('REL_B',100),('ZERO',0)] if minute<4 else []):publish(p,prefix+'.raw',event(symbol,minute,0,100,qty))
   publish(p,prefix+'.raw',event('ROLLING',minute,0,100,(minute+1)*10))
   if minute==0:
    publish(p,prefix+'.raw',event('VWAPTEST',0,0,100,1));publish(p,prefix+'.raw',event('VWAPTEST',0,1,110,3))
  publish(p,prefix+'.raw',event('__watermark__',10,0,1,0))
  where='run_id='+sql_literal(run)
  wait_for(lambda:len(query(f"SELECT * FROM indicators WHERE {where} AND indicator_type='ohlc'"))>=20,'all enhanced candles')
  rows=query(f"SELECT * FROM indicators WHERE {where} AND indicator_type='ohlc'")
  for c in rows:
   if c['instrument']=='VWAPTEST':assert abs(c['vwap']-107.5)<1e-8,c
   if c['instrument']=='ZERO':assert c['vwap'] is None and c['relative_volume'] is None,c
   if c['instrument']=='ROLLING' and c['window_ms']==base+6*60000:
    assert c['baseline_count']==5 and c['volume_baseline']==40 and c['relative_volume']==1.75,c
   if c['instrument'].startswith('REL_'):
    minute=(c['window_ms']-base)//60000
    if minute<3:assert c['relative_volume'] is None,c
    elif c['instrument']=='REL_A':assert c['baseline_count']==3 and c['volume_baseline']==20 and c['relative_volume']==5,c
    else:assert c['relative_volume']==1,c
  alerts=wait_for(lambda:query(f"SELECT * FROM alert_events WHERE {where} AND rule_id='relative-volume-v1' AND status='processed'"),'relative-volume alert through Redis')
  assert len(alerts)==1 and alerts[0]['instrument']=='REL_A' and alerts[0]['reference_value']==20,alerts
  result={'status':'passed','run_id':run,'vwap_expected':107.5,'relative_volume_expected':5,'baseline_expected':20,'warmup_and_zero_volume':'passed','rolling_five_window_baseline':'passed','processed_relative_alerts':1}
  Path('artifacts/enhancements.json').write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))
 finally:
  for job in requests.get(REST+'/jobs/overview',timeout=10).json()['jobs']:
   if job['name']=='market-replay-'+run+'-analytics' and job['state']=='RUNNING':requests.patch(REST+'/jobs/'+job['jid'],params={'mode':'cancel'},timeout=10).raise_for_status()
if __name__=='__main__':main()
