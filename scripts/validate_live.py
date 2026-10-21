"""Cross-check finalized real Finnhub candles against stored real trades."""
import json,time,math
from pathlib import Path
from collections import defaultdict
import requests
ROOT=Path(__file__).resolve().parents[1]
def query(sql):
    r=requests.get('http://localhost:9000/exec',params={'query':sql},timeout=20);r.raise_for_status();d=r.json()
    return [dict(zip([c['name'] for c in d['columns']],row)) for row in d['dataset']]
def main():
    trades=query("SELECT * FROM market_events WHERE mode='live' AND source='finnhub' AND event_type='trade' ORDER BY event_ms,event_id")
    assert trades,'No real trades received'
    groups=defaultdict(list)
    for t in trades: groups[(t['instrument'],t['run_id'],t['event_ms']//60000*60000)].append(t)
    candles=query("SELECT * FROM indicators WHERE mode='live' AND source='finnhub' AND indicator_type='ohlc'")
    verified=[];errors=[]
    for c in candles:
        rows=groups.get((c['instrument'],c['run_id'],c['window_ms']))
        if not rows: continue
        expected={'open_price':rows[0]['price'],'close_price':rows[-1]['price'],'high':max(t['price'] for t in rows),'low':min(t['price'] for t in rows),'volume':sum(t['quantity'] for t in rows),'trade_count':len(rows)}
        for k,v in expected.items():
            if not math.isclose(c[k],v,rel_tol=1e-9,abs_tol=1e-8): errors.append({'symbol':c['instrument'],'window':c['window_ms'],'field':k,'expected':v,'actual':c[k]})
        verified.append({'instrument':c['instrument'],'run_id':c['run_id'],'window_ms':c['window_ms'],'trade_count':len(rows)})
    present={(c['instrument'],c['run_id'],c['window_ms']) for c in candles}
    cutoff=max(t['event_ms'] for t in trades)-5000
    missing=[list(k) for k in groups if k[2]+60000<cutoff and k not in present]
    assert not missing,('Missing finalized real candles',missing)
    assert not errors,errors
    result={'status':'passed','recorded_epoch_ms':int(time.time()*1000),'source':'finnhub','symbols':sorted({t['instrument'] for t in trades}),'real_trades':len(trades),'verified_candles':len(verified),'candle_symbols':sorted({x['instrument'] for x in verified}),'single_trade_candles':sum(x['trade_count']==1 for x in verified),'errors':errors,'checked':verified}
    assert result['verified_candles'] and 'NVDA' in result['candle_symbols'],result
    (ROOT/'artifacts/live-validation.json').write_text(json.dumps(result,indent=2));print(json.dumps({k:v for k,v in result.items() if k!='checked'},indent=2))
if __name__=='__main__':main()
