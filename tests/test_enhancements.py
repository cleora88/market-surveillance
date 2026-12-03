from market.monitor import feed_status

def test_feed_status_distinguishes_waiting_disconnect_and_stale():
 assert feed_status({},100000)==0
 assert feed_status({'at':100000,'state':'disconnected','last_trade_ms':99999},100000)==0
 assert feed_status({'at':100000,'state':'connected_waiting','last_trade_ms':0},100000)==2
 assert feed_status({'at':100000,'state':'connected','last_trade_ms':99999},100000)==1
 assert feed_status({'at':100000,'state':'connected','last_trade_ms':1},100000)==2
 assert feed_status({'at':1,'state':'connected','last_trade_ms':99999},100000)==0
 assert feed_status({'at':100000,'state':'connecting'},100000)==3


def test_summary_ranks_observed_volume_and_movement_per_mode(monkeypatch):
 from market import jobs
 written=[]
 def query(sql):
  if 'first(price)' in sql:
   return [dict(instrument='A',mode='live',open_price=100,close_price=110,trade_count=2,volume=20,vwap=105),dict(instrument='B',mode='live',open_price=100,close_price=80,trade_count=3,volume=10,vwap=90),dict(instrument='C',mode='synthetic',open_price=1,close_price=10,trade_count=1,volume=100,vwap=5)]
  return [{'n':2}]
 monkeypatch.setattr(jobs,'query',query)
 monkeypatch.setattr(jobs,'insert',lambda table,row:written.append(row))
 assert jobs.daily_summary('2026-12-01')['summaries']==3
 by_symbol={x['instrument']:x for x in written}
 assert by_symbol['A']['volume_rank']==1 and by_symbol['A']['movement_rank']==2
 assert by_symbol['B']['volume_rank']==2 and by_symbol['B']['movement_rank']==1
 assert by_symbol['C']['volume_rank']==1 and by_symbol['C']['movement_rank']==1
 assert by_symbol['A']['vwap']==105 and by_symbol['A']['alert_count']==2


def test_daily_summary_sql_uses_real_weighting_and_persists_ranks(monkeypatch):
 import os,time
 import pytest
 if not os.getenv('QUESTDB_TEST_URL'):pytest.skip('Requires project QuestDB')
 from market import jobs
 from market.storage import persist
 from market.common import query
 monkeypatch.setenv('QUESTDB_URL',os.environ['QUESTDB_TEST_URL'])
 # Fixed test identities are idempotent and outside the actual market timeline.
 base=978523200000
 for symbol,prices,quantities in [('SUMTESTA',[100,110],[1,3]),('SUMTESTB',[200,160],[10,10])]:
  for index,(price,qty) in enumerate(zip(prices,quantities)):
   persist('market_events',dict(event_id=symbol+str(index),instrument=symbol,event_type='trade',event_ms=base+index*1000,ingested_ms=base,published_ms=base,source='summary-fixture',mode='synthetic',run_id='summary-e2e-v1',price=price,quantity=qty),'event_ms')
 for _ in range(30):
  if query("SELECT count() AS n FROM market_events WHERE run_id='summary-e2e-v1'")[0]['n']==4:break
  time.sleep(.2)
 jobs.daily_summary('2001-01-03')
 for _ in range(30):
  rows=query("SELECT * FROM daily_summaries WHERE market_date='2001-01-03' AND mode='synthetic'")
  if len(rows)>=2:break
  time.sleep(.2)
 a=next(row for row in rows if row['instrument']=='SUMTESTA')
 b=next(row for row in rows if row['instrument']=='SUMTESTB')
 assert a['vwap']==107.5 and a['volume']==4 and a['trade_count']==2,a
 assert b['vwap']==180 and b['volume_rank']==1 and b['movement_rank']==1,b
 assert a['volume_rank']==2 and a['movement_rank']==2,a
