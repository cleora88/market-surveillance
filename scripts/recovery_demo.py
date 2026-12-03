"""Controlled sink recovery demo. Keeps live collection running; preserves all data.

Uses labeled replay records in an isolated normalized topic. This demonstrates
broker buffering and sink recovery, not exchange traffic or Flink checkpointing.
"""
import argparse,json,subprocess,time,uuid
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
def compose(*args):
 return subprocess.check_output(['docker','compose',*args],cwd=ROOT,text=True,stderr=subprocess.STDOUT)
def inside(code):
 return json.loads(compose('exec','-T','collector','python','-c',code).strip().splitlines()[-1])
def main():
 parser=argparse.ArgumentParser();parser.add_argument('--pause-seconds',type=int,default=10);args=parser.parse_args()
 if not 3<=args.pause_seconds<=30:raise ValueError('Pause must be 3 to 30 seconds')
 run='recoverydemo-'+uuid.uuid4().hex[:10];topic='market.replay.'+run+'.normalized'
 result={'run_id':run,'topic':topic,'records':50,'source':'recovery-demo','mode':'replay'}
 inside("from confluent_kafka.admin import AdminClient,NewTopic; import os,json; a=AdminClient({'bootstrap.servers':os.environ['KAFKA_BOOTSTRAP']}); [f.result(20) for f in a.create_topics([NewTopic("+repr(topic)+",1,1)]).values()]; print('{}')")
 def measure():
  return inside("import json; from market.common import query; from market.monitor import sample; n=query(\"SELECT count() AS n FROM market_events WHERE run_id='"+run+"'\")[0]['n']; sample('recovery-demo','unpersisted_demo_records',50-n,run_id='"+run+"'); print(json.dumps({'saved':n,'backlog':50-n}))")
 started=time.monotonic();print('Pausing only the sinks service; live collector stays running.',flush=True)
 compose('stop','sinks')
 try:
  inside("import json; from market.common import producer,publish,now_ms; p=producer(); at=now_ms(); [publish(p,"+repr(topic)+",dict(event_id='"+run+"-'+str(i),instrument='RECOVERYDEMO',event_type='trade',event_ms=at+i,published_ms=at,ingested_ms=at,price=100,quantity=1,currency='USD',source='recovery-demo',mode='replay',run_id='"+run+"')) for i in range(50)]; print('{}')")
  before=measure();assert before['saved']==0,before
  result['peak_demo_backlog']=before['backlog'];print('Queued 50 labeled demo records in Redpanda.',flush=True)
  time.sleep(args.pause_seconds)
 finally:
  restarted_at=time.monotonic()
  compose('start','sinks')
 print('Sinks restarted; waiting for all 50 records to persist.',flush=True)
 deadline=time.monotonic()+90
 while time.monotonic()<deadline:
  state=measure()
  if state['saved']==50:break
  time.sleep(2)
 else:raise AssertionError('Recovery did not persist every demo record')
 result.update(status='passed',saved=50,remaining_demo_backlog=0,pause_seconds=args.pause_seconds,drain_seconds=round(time.monotonic()-restarted_at,2),elapsed_seconds=round(time.monotonic()-started,2))
 inside("import json; from market.monitor import sample; sample('recovery-demo','completed',1,run_id='"+run+"'); sample('recovery-demo','elapsed_seconds',"+str(result['elapsed_seconds'])+",'seconds',run_id='"+run+"'); print('{}')")
 (ROOT/'artifacts/recovery-demo.json').write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))
if __name__=='__main__':main()
