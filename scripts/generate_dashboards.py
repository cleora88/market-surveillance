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
    if uid=='market-incident':
        variables[0]=variable('mode', "SELECT DISTINCT mode FROM market_events WHERE mode IN ('live','replay')",'live')
        variables.append(dict(name='alert',type='textbox',hide=2,current={'text':'.*','value':'.*'},query='.*'))
    if not replay:
        for item in panels:
            for target in item.get('targets',[]):
                target['rawSql']=target['rawSql'].replace("mode IN (${mode:sqlstring})", "mode='live'").replace(" AND run_id ~ '${run:regex}'",'')
    variables[-1]['sort']=0
    if not replay:
        variables[-1].update(hide=2, query="SELECT '.*'", definition="SELECT '.*'", current={'text':'All live sessions','value':'.*'})
        variables[0]['hide']=2
    if uid in ('market-health','market-comparison','market-summary'):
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
                                   ('market-health','Pipeline'),('market-comparison','Compare'),('market-summary','Daily summary'),('market-replay','Replay')]])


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
    # Status is global to the socket; prices and indicators remain stock-specific.
    status=panel('Live feed connection',"SELECT ts AS time,value FROM operational_samples WHERE service='collector' AND metric='feed_status' ORDER BY ts DESC LIMIT 1",'stat',y=37,w=12,h=5,
                 description='Global collector status. Waiting is not a declaration that the market is closed. Telemetry older than 60 seconds is unknown.')
    status['targets'][0]['rawSql']="SELECT ts AS time,CASE WHEN ts < dateadd('s',-60,now()) THEN -1 ELSE value END AS value FROM operational_samples WHERE service='collector' AND metric='feed_status' ORDER BY ts DESC LIMIT 1"
    status['fieldConfig']['defaults']['mappings']=[{'type':'value','options':{'-1':{'text':'Unknown — monitor stale','color':'gray'},'0':{'text':'Disconnected','color':'red'},'1':{'text':'Receiving trades','color':'green'},'2':{'text':'Connected — waiting for trades','color':'yellow'},'3':{'text':'Connecting','color':'orange'}}}]
    market.extend([status,
        panel('Last observed trade age',"SELECT now() AS time,CASE WHEN last_received>cast(now() AS LONG)/1000.0 THEN 0 ELSE (cast(now() AS LONG)/1000.0-last_received)/1000.0 END AS seconds FROM (SELECT max(ingested_ms) AS last_received FROM market_events WHERE mode='live' AND instrument IN (${symbol:sqlstring}) AND event_type='trade')",'stat',x=12,y=37,w=12,h=5,unit='s',description='Time since local receipt of the selected stock trade. Provider event timestamps remain visible in the last-trade table.'),
        panel('One-minute VWAP',f"SELECT ts AS time,vwap FROM indicators WHERE $__timeFilter(ts) AND {FILTER} AND indicator_type='ohlc' ORDER BY ts",y=42,w=12,unit='currencyUSD',description='SUM(price × quantity) / SUM(quantity); null if total quantity is zero.'),
        panel('Relative traded volume',f"SELECT ts AS time,relative_volume FROM indicators WHERE $__timeFilter(ts) AND {FILTER} AND indicator_type='ohlc' ORDER BY ts",x=12,y=42,w=12,description='Current volume / mean of up to five prior nonempty minutes in this session. At least three prior minutes required. No prior volume means unknown.')])
    for item in market:
        if item['title'] in ('Live feed connection','Last observed trade age'):
            item['gridPos']['y']=3
            item['fieldConfig']['defaults']['noValue']='Unknown — no measurement'
        elif item['gridPos']['y']>=3:
            item['gridPos']['y']+=5
    alerts[1]['targets'][0]['rawSql']=alerts[1]['targets'][0]['rawSql'].replace('SELECT ts,instrument,','SELECT ts,CAST(event_ms-300000 AS STRING) AS investigate_from,CAST(event_ms+300000 AS STRING) AS investigate_to,alert_id,mode,instrument,')
    incident_link='/d/market-incident?var-symbol=${__data.fields["instrument"]}&var-mode=${__data.fields["mode"]}&var-run=${__data.fields["run_id"]}&var-alert=${__data.fields["alert_id"]}&from=${__data.fields["investigate_from"]}&to=${__data.fields["investigate_to"]}'
    alerts[1]['fieldConfig']['overrides']=[{'matcher':{'id':'byName','options':'alert_id'},'properties':[{'id':'links','value':[{'title':'Investigate this alert','url':incident_link}]}]}]
    for field in ('investigate_from','investigate_to'):
        alerts[1]['fieldConfig']['overrides'].append({'matcher':{'id':'byName','options':field},'properties':[{'id':'custom.hidden','value':True},{'id':'unit','value':'string'}]})
    replay_panels[-1]['targets'][0]['rawSql']=replay_panels[-1]['targets'][0]['rawSql'].replace('SELECT ts,instrument,','SELECT ts,CAST(event_ms-300000 AS STRING) AS investigate_from,CAST(event_ms+300000 AS STRING) AS investigate_to,alert_id,mode,run_id,instrument,')
    replay_panels[-1]['fieldConfig']['overrides']=alerts[1]['fieldConfig']['overrides']
    health.extend([
        panel('Live result backlog',"SELECT ts AS time,value FROM operational_samples WHERE $__timeFilter(ts) AND metric='live_sink_backlog' ORDER BY ts",y=35,w=12,description='Uncommitted messages in the four live result topics. Not replay lag. Missing measurements are unknown.'),
        panel('Backlog measurement errors',"SELECT ts AS time,value FROM operational_samples WHERE $__timeFilter(ts) AND metric='backlog_probe_failed' ORDER BY ts",x=12,y=35,w=12),
        panel('Recovery demonstration evidence',"SELECT ts,service,metric,value,run_id FROM operational_samples WHERE service='recovery-demo' ORDER BY ts DESC LIMIT 30",'table',y=43,w=24,description='Recorded by scripts/recovery_demo.py. Only the sinks service is temporarily stopped. Live collection continues.'),
        panel('Broker input events per second',"SELECT ts AS time,value FROM operational_samples WHERE $__timeFilter(ts) AND metric='raw_events_per_second' ORDER BY ts",x=12,y=51,w=12,unit='ops',description='Broker raw-topic end-offset change per second; distinct from persistence throughput during catch-up.'),
        panel('Live feed state',status['targets'][0]['rawSql'],'stat',y=51,w=12)])
    health[-1]['fieldConfig']['defaults']['mappings']=status['fieldConfig']['defaults']['mappings']
    comparison=[panel('OBSERVED STOCK COMPARISON',kind='text',w=24,h=3,description='### Compare the received trades\nBased on finalized Flink one-minute candles in the selected interval. Change is last observed close versus first observed open, not an official daily return. No-trade stocks are omitted.'),
        panel('Observed change and volume',"SELECT instrument,100.0*(last(close_price)/first(open_price)-1) AS observed_change_pct,sum(volume) AS observed_volume,sum(trade_count) AS trades,count() AS completed_candles FROM indicators WHERE $__timeFilter(ts) AND mode='live' AND indicator_type='ohlc' GROUP BY instrument ORDER BY observed_change_pct DESC",'table',y=3,w=24,h=10),
        panel('Minute volume by stock',"SELECT ts AS time,instrument AS metric,volume FROM indicators WHERE $__timeFilter(ts) AND mode='live' AND indicator_type='ohlc' ORDER BY ts",y=13,w=12),
        panel('Minute change by stock',"SELECT ts AS time,instrument AS metric,change_pct FROM indicators WHERE $__timeFilter(ts) AND mode='live' AND indicator_type='ohlc' ORDER BY ts",x=12,y=13,w=12,unit='percent')]
    summary=[panel('DAILY OBSERVATIONS',kind='text',w=24,h=3,description='### Recorded daily summary\nDagster generates the previous Casablanca calendar day at 02:00. A manually generated current day is provisional. Rankings use observed volume and absolute observed first/last change, not official exchange totals. The table shows the most recent recorded day, independently of the time picker.'),
        panel('Most recent observed day',"SELECT market_date,instrument,volume_rank,movement_rank,volume,vwap,trade_count,change_pct,alert_count,quality_count FROM daily_summaries WHERE mode='live' AND market_date=(SELECT max(market_date) FROM daily_summaries WHERE mode='live') ORDER BY volume_rank",'table',y=3,w=24,h=12)]
    incident=[panel('INCIDENT CONTEXT',kind='text',w=24,h=3,description='### Investigate the selected alert\nOpened from an alert ID with a five-minute context on each side. Processed means persisted, not human reviewed. Source mode and run keep replay evidence distinct from live data.'),
        panel('Selected alert',f"SELECT ts,alert_id,instrument,rule_id,severity,observed_value,threshold_value,reference_value,status FROM alert_events WHERE {FILTER} AND alert_id ~ '${{alert:regex}}' ORDER BY ts",'table',y=3,w=24,h=8),
        panel('Trade prices around incident',f"SELECT ts AS time,price FROM market_events WHERE $__timeFilter(ts) AND {FILTER} AND event_type='trade' ORDER BY ts",y=11,w=12,unit='currencyUSD'),
        panel('Volume and baseline',f"SELECT ts AS time,volume,volume_baseline FROM indicators WHERE $__timeFilter(ts) AND {FILTER} AND indicator_type='ohlc' ORDER BY ts",x=12,y=11,w=12),
        panel('Trade evidence',f"SELECT ts,event_id,price,quantity,source FROM market_events WHERE $__timeFilter(ts) AND {FILTER} AND event_type='trade' ORDER BY ts",'table',y=19,w=24)]
    out=ROOT/'infra/grafana/dashboards'
    out.mkdir(parents=True,exist_ok=True)
    for name,uid,title,panels,is_replay in [
        ('market','market-overview','Market Surveillance | Overview',market,False),
        ('alerts','market-alerts','Market Surveillance | Alerts',alerts,False),
        ('health','market-health','Market Surveillance | Pipeline Health',health,False),
        ('replay','market-replay','Market Surveillance | Replay Lab',replay_panels,True),
        ('comparison','market-comparison','Market Surveillance | Stock Comparison',comparison,False),
        ('summary','market-summary','Market Surveillance | Daily Summary',summary,False),
        ('incident','market-incident','Market Surveillance | Incident Investigation',incident,True)]:
        (out/(name+'.json')).write_text(json.dumps(dashboard(uid,title,panels,is_replay),indent=2),encoding='utf-8')


if __name__=='__main__':
    main()
