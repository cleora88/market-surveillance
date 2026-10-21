"""Measured replay experiments, not a claim about production capacity."""
import json
import statistics
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from market.common import query, sql_literal
from market.jobs import import_history, replay


def main():
    import_history()
    live_columns='ts,record_id,instrument,mode,run_id,open_price,high,low,close_price,volume,trade_count'
    baseline=query(f"SELECT {live_columns} FROM indicators WHERE mode <> 'replay' AND indicator_type='ohlc' ORDER BY ts,record_id LIMIT 20")
    rows=query("SELECT min(ts) AS start,max(ts) AS finish FROM market_events WHERE run_id='historical-fixture-v1'")
    start=rows[0]['start']
    end=rows[0]['finish']
    results=[]
    for speed in (10,100):
        finish=(datetime.fromisoformat(end.replace('Z','+00:00'))+timedelta(milliseconds=1)).isoformat()
        result=replay(start=start,end=finish,symbols='',speed=speed,source_mode='synthetic')
        delays=query('SELECT persisted_ms-published_ms AS delay FROM market_events WHERE run_id='+sql_literal(result['run_id']))
        values=sorted(x['delay'] for x in delays if x['delay'] is not None)
        if values:
            result.update(p50_ms=statistics.median(values),p95_ms=values[min(len(values)-1,int(len(values)*0.95))])
        result['end_to_end_events_per_second']=result['events']/result['elapsed_seconds']
        after=query(f"SELECT {live_columns} FROM indicators WHERE mode <> 'replay' AND indicator_type='ohlc' ORDER BY ts,record_id LIMIT 20")
        assert after==baseline,'Replay modified previously closed live candles'
        result['live_candles_unchanged']=True
        results.append(result)
    Path('artifacts').mkdir(exist_ok=True)
    Path('artifacts/benchmark.json').write_text(json.dumps(results,indent=2))
    print(json.dumps(results,indent=2))


if __name__=='__main__':
    main()
