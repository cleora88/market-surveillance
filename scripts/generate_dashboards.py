"""Generate versioned Grafana dashboards using the built-in PostgreSQL data source."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DS = {'type': 'postgres', 'uid': 'questdb'}
FILTER = "mode IN (${mode:sqlstring}) AND instrument IN (${symbol:sqlstring}) AND run_id ~ '${run:regex}'"


def variable(name, sql, selected=None, all_values=False):
    v = dict(name=name, label=name.title(), type='query', datasource=DS,
             query=sql, definition=sql, refresh=1, sort=1, multi=all_values, includeAll=all_values)
    if all_values:
        v.update(allValue='.*' if name=='run' else None,
                 current={'text':'All','value':'$__all'})
    elif selected:
        v['current'] = {'text':selected,'value':selected}
    return v


def panel(title, sql='', kind='timeseries', x=0, y=0, w=12, h=8, unit='short', description=''):
    p = dict(title=title, type=kind, gridPos={'x':x,'y':y,'w':w,'h':h},
             datasource=DS, description=description,
             fieldConfig={'defaults': {'unit':unit, 'color':{'mode':'palette-classic'},
                  'custom':{'lineWidth':2,'fillOpacity':12,'showPoints':'never'}},'overrides':[]},
             options={'tooltip':{'mode':'multi'},'legend':{'displayMode':'list','placement':'bottom'}})
    if kind == 'text':
        p['options'] = {'mode':'markdown','content':description}
        p.pop('datasource')
    else:
        p['targets'] = [dict(refId='A',datasource=DS,rawSql=sql,rawQuery=True,
                            format='table' if kind=='table' else 'time_series',editorMode='code')]
    if kind=='stat':
        p['options'] = {'reduceOptions':{'calcs':['lastNotNull'],'fields':'','values':False},
                        'colorMode':'value','graphMode':'area','textMode':'auto'}
    return p


def dashboard(uid, title, panels, replay=False):
    variables = [variable('mode', "SELECT DISTINCT mode FROM market_events WHERE mode='replay'" if replay else "SELECT 'live'", 'replay' if replay else 'live'),
                 variable('symbol', "SELECT DISTINCT instrument FROM market_events WHERE mode IN (${mode:sqlstring}) ORDER BY instrument", 'AAPL'),
                 variable('run', "SELECT run_id FROM market_events WHERE mode IN (${mode:sqlstring}) AND instrument IN (${symbol:sqlstring}) GROUP BY run_id ORDER BY max(published_ms) DESC")]
    if not replay:
        for item in panels:
            for target in item.get('targets',[]):
                target['rawSql']=target['rawSql'].replace("mode IN (${mode:sqlstring})", "mode='live'").replace(" AND run_id ~ '${run:regex}'",'')
    variables[-1]['sort']=0
    if not replay:
        variables[-1].update(hide=2, query="SELECT '.*'", definition="SELECT '.*'", current={'text':'All live sessions','value':'.*'})
        variables[0]['hide']=2
    if uid=='market-health':
        for v in variables: v['hide']=2
    for i,p in enumerate(panels,1):
        p['id']=i
        if p['type']=='text' and p['gridPos']['y']==0:
            p['gridPos']['h']=5
        elif p['gridPos']['y']>=3:
            p['gridPos']['y']+=2
    return dict(uid=uid,title=title,tags=['Big Data','UIR','Market Surveillance'],schemaVersion=41,
                version=1,editable=True,timezone='Africa/Casablanca',refresh='5s',
                time={'from':'now-30m','to':'now'},templating={'list':variables},panels=panels,
                links=[{'title':n,'url':'/d/'+u+('?var-mode=replay' if u=='market-replay' else ''),'type':'link','keepTime':True,'includeVars':u!='market-replay'}
                       for u,n in [('market-overview','Market'),('market-alerts','Alerts'),
                                   ('market-health','Pipeline'),('market-replay','Replay')]])


def main():
    intro = panel('MARKET SURVEILLANCE',kind='text',w=24,h=3,description=
        '### Real-time market intelligence\nWebSocket → Redpanda → Flink SQL → QuestDB / Redis Streams → Grafana. '
        '**Real Finnhub trades.** Select a stock and time range. Candles finalize after event-time progress; quiet periods have no invented trades. Bid/ask spread is unavailable from this trade feed. '
        '[Open Dagster operations](http://localhost:3001) · [Flink jobs](http://localhost:8081)')
    candles_sql = f'''SELECT ts AS time,open_price AS open,high,low,close_price AS close,volume
                     FROM indicators WHERE $__timeFilter(ts) AND {FILTER} AND indicator_type='ohlc' ORDER BY ts'''
    candle = panel('One-minute candles',candles_sql,'candlestick',y=3,w=16,h=10,unit='currencyUSD')
    candle['options']={'mode':'candles','candleStyle':'candles','colorStrategy':'open-close',
                       'fields':{'open':'open','high':'high','low':'low','close':'close','volume':'volume'}}
    market = [intro,candle,
        panel('Latest trade in selected interval', f"SELECT ts AS time,price FROM market_events WHERE $__timeFilter(ts) AND {FILTER} AND event_type='trade' ORDER BY ts DESC LIMIT 1",'stat',x=16,y=3,w=8,h=5,unit='currencyUSD'),
        panel('Traded volume / minute',f"SELECT ts AS time,volume FROM indicators WHERE $__timeFilter(ts) AND {FILTER} AND indicator_type='ohlc' ORDER BY ts",x=16,y=8,w=8,h=5),
        panel('Five-minute trade-price average',f"SELECT ts AS time,average_price FROM indicators WHERE $__timeFilter(ts) AND {FILTER} AND indicator_type='sma5' ORDER BY ts",y=13,unit='currencyUSD',description='Five-minute hopping average of trade prices, emitted every minute; not a volume-weighted average.'),
        panel('Price movement / minute',f"SELECT ts AS time,change_pct FROM indicators WHERE $__timeFilter(ts) AND {FILTER} AND indicator_type='ohlc' ORDER BY ts",x=12,y=13,unit='percent'),
        panel('Daily summaries',f"SELECT ts,instrument,market_date,open_price,close_price,change_pct,alert_count,quality_count,trade_count FROM daily_summaries WHERE mode IN (${{mode:sqlstring}}) AND instrument IN (${{symbol:sqlstring}}) ORDER BY ts DESC LIMIT 50",'table',y=21,w=24)]
    market.append(panel('Latest received trade (UTC)', f"SELECT ts,instrument,price,quantity,source FROM market_events WHERE mode='live' AND instrument IN (${{symbol:sqlstring}}) AND event_type='trade' ORDER BY ts DESC LIMIT 1", 'table',y=29,w=24,description='Last stored real trade, independent of the selected time range. No new trade means waiting, not a simulated price.'))
    alerts = [panel('ALERT INVESTIGATION',kind='text',w=24,h=3,description='### Explain every incident\nSeverity, observed value and configured threshold are retained with each alert. **Processed** means persisted by the consumer; it does not mean a human reviewed it.'),
        panel('Alert history',f"SELECT ts,instrument,rule_id,severity,observed_value,threshold_value,reference_value,status,run_id FROM alert_events WHERE $__timeFilter(ts) AND {FILTER} ORDER BY ts DESC LIMIT 200",'table',y=3,w=24,h=11),
        panel('Price context',f"SELECT ts AS time,price FROM market_events WHERE $__timeFilter(ts) AND {FILTER} AND event_type='trade' ORDER BY ts",y=14,w=16,unit='currencyUSD'),
        panel('Data-quality events',f"SELECT ts,instrument,reason,event_id FROM quality_events WHERE $__timeFilter(ts) AND {FILTER} ORDER BY ts DESC LIMIT 100",'table',x=16,y=14,w=8)]
    health = [panel('PIPELINE OPERATIONS',kind='text',w=24,h=3,description='### Is the data arriving reliably?\nHeartbeat age above 60 seconds indicates a stale service. Missing measurements are unknown. Replay processing delay is measured from replay publication, not historical event time.'),
        panel('Service heartbeat age',"SELECT ts AS time,service AS metric,value FROM operational_samples WHERE $__timeFilter(ts) AND metric='heartbeat_age_seconds' ORDER BY ts",y=3,unit='s'),
        panel('Running Flink jobs',"SELECT ts AS time,value FROM operational_samples WHERE $__timeFilter(ts) AND service='flink' AND metric='running_jobs' ORDER BY ts",x=12,y=3),
        panel('Recent input throughput',"SELECT ts AS time,mode AS metric,value FROM operational_samples WHERE $__timeFilter(ts) AND metric='events_per_second' ORDER BY ts",y=11,unit='ops'),
        panel('Processing delay',"SELECT ts AS time,mode AS metric,value FROM operational_samples WHERE $__timeFilter(ts) AND metric='processing_delay_ms' ORDER BY ts",x=12,y=11,unit='ms'),
        panel('Pending Redis alerts',"SELECT ts AS time,mode AS metric,value FROM operational_samples WHERE $__timeFilter(ts) AND metric='pending_alerts' ORDER BY ts",y=19),
        panel('Rejected / stale data',"SELECT ts,service,metric,value FROM operational_samples WHERE metric IN ('stale_instruments','empty_feed') ORDER BY ts DESC LIMIT 30",'table',x=12,y=19),
        panel('Quarantine',"SELECT ts,reason,mode,raw FROM quarantine WHERE $__timeFilter(ts) ORDER BY ts DESC LIMIT 50",'table',y=27,w=24)]
    replay_panels = [panel('HISTORICAL REPLAY LAB',kind='text',w=24,h=3,description='### Reproduce an incident\nLaunch replay_job in [Dagster](http://localhost:3001), then select the run above. Set the time picker to the **original event interval**. Results use original event time; every run has isolated topics and a fresh Flink job.'),
        panel('Replayed trades',f"SELECT ts AS time,price FROM market_events WHERE $__timeFilter(ts) AND {FILTER} AND event_type='trade' ORDER BY ts",y=3,w=16,unit='currencyUSD'),
        panel('Replay processing delay',"SELECT ts AS time,persisted_ms-published_ms AS delay_ms FROM market_events WHERE mode='replay' AND run_id ~ '${run:regex}' ORDER BY ts",x=16,y=3,w=8,unit='ms'),
        panel('Replayed candles',candles_sql,'table',y=11,w=12),
        panel('Reproduced alerts',f"SELECT ts,instrument,rule_id,severity,observed_value,status FROM alert_events WHERE {FILTER} ORDER BY ts DESC LIMIT 100",'table',x=12,y=11)]
    out=ROOT/'infra/grafana/dashboards'
    out.mkdir(parents=True,exist_ok=True)
    for name,uid,title,panels,is_replay in [
        ('market','market-overview','Market Surveillance | Overview',market,False),
        ('alerts','market-alerts','Market Surveillance | Alerts',alerts,False),
        ('health','market-health','Market Surveillance | Pipeline Health',health,False),
        ('replay','market-replay','Market Surveillance | Replay Lab',replay_panels,True)]:
        (out/(name+'.json')).write_text(json.dumps(dashboard(uid,title,panels,is_replay),indent=2),encoding='utf-8')


if __name__=='__main__':
    main()
