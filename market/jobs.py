import json
import os
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from confluent_kafka.admin import AdminClient, NewTopic

from market.common import identity, insert, now_ms, producer, publish, query, redis_client, sql_literal, timestamp
from market.contracts import validate
from market.flink import REST, submit


def import_history(path='fixtures/history.jsonl'):
    root = Path('fixtures').resolve()
    target = Path(path).resolve()
    if not target.is_relative_to(root) or not target.is_file():
        raise ValueError('Import must name an existing JSONL file inside fixtures/')
    count = 0
    for line in target.read_text(encoding='utf-8').splitlines():
        if not line.strip():
            continue
        event = validate(json.loads(line))
        # Historical imports bypass live event-time watermarks and retain provenance.
        from market.storage import persist
        event['ingested_ms'] = event['published_ms'] = now_ms()
        if event['event_type']=='quote' and event['ask']<event['bid']:
            persist('quality_events',{**event,'reason':'crossed_quote','observed_ms':now_ms()},'event_ms')
            continue
        persist('market_events', event, 'event_ms')
        count += 1
    return {'imported': count, 'path': str(target)}


def quality_check():
    symbols=[s.strip() for s in os.getenv('SYMBOLS','AAPL,MSFT,NVDA,AMZN,GOOGL').split(',') if s.strip()]
    if not symbols:
        raise ValueError('Configure at least one monitored instrument')
    selected=','.join(sql_literal(s) for s in symbols)
    active_mode='live' if os.getenv('FEED_MODE','synthetic')=='finnhub' else 'synthetic'
    rows = query('''SELECT mode,instrument,max(ingested_ms) AS latest_ingested_ms,
      max(event_ms) AS latest_event_ms,count() AS records FROM market_events
      WHERE mode='''+sql_literal(active_mode)+''' AND ts > dateadd('d',-1,now()) AND instrument IN ('''+selected+''') GROUP BY mode,instrument''')
    r = redis_client()
    state = {'checked_ms': now_ms(), 'instruments': rows,
             'empty': not bool(rows),
             'stale': [x['instrument'] for x in rows
                       if now_ms()-x['latest_ingested_ms']>60000 or now_ms()-x['latest_event_ms']>60000]}
    state['missing']=sorted(set(symbols)-{x['instrument'] for x in rows})
    state['stale']=sorted(set(state['stale'])|set(state['missing']))
    r.set('quality:last', json.dumps(state))
    from market.monitor import sample
    sample('quality', 'stale_instruments', len(state['stale']))
    sample('quality', 'empty_feed', int(state['empty']))
    return state


def daily_summary(day=''):
    zone = ZoneInfo('Africa/Casablanca')
    date = (datetime.now(zone).date() - timedelta(days=1)) if not day else datetime.strptime(day, '%Y-%m-%d').date()
    start = datetime.combine(date, datetime.min.time(), zone)
    end = start + timedelta(days=1)
    where = f'ts >= {sql_literal(start.isoformat())} AND ts < {sql_literal(end.isoformat())}'
    trades = query(f'''SELECT instrument,mode,first(price) AS open_price,last(price) AS close_price,
                        sum(quantity) AS volume,sum(price*quantity)/nullif(sum(quantity),0) AS vwap,
                        count() AS trade_count FROM market_events WHERE {where} AND event_type='trade'
                        AND mode <> 'replay' GROUP BY instrument,mode''')
    rankings = {}
    for mode in {row['mode'] for row in trades}:
        group = [row for row in trades if row['mode']==mode]
        by_volume = sorted(group,key=lambda row:(-row['volume'],row['instrument']))
        by_move = sorted(group,key=lambda row:(-abs(row['close_price']/row['open_price']-1),row['instrument']))
        for row in group:
            rankings[(mode,row['instrument'])]=(by_volume.index(row)+1,by_move.index(row)+1)
    for row in trades:
        selector = f"instrument={sql_literal(row['instrument'])} AND mode={sql_literal(row['mode'])}"
        alerts = query(f"SELECT count() AS n FROM alert_events WHERE {where} AND {selector} AND status='created'")[0]['n']
        quality = query(f'SELECT count() AS n FROM quality_events WHERE {where} AND {selector}')[0]['n']
        insert('daily_summaries', dict(ts=start.isoformat(), record_id=identity(str(date), row['instrument'], row['mode']),
               instrument=row['instrument'], mode=row['mode'], run_id='daily', market_date=str(date), timezone=str(zone),
               open_price=row['open_price'], close_price=row['close_price'],
               change_pct=100*(row['close_price']/row['open_price']-1),
               alert_count=alerts, quality_count=quality, trade_count=row['trade_count'], generated_ms=now_ms(),
               volume=row['volume'],vwap=row['vwap'],
               volume_rank=rankings[(row['mode'],row['instrument'])][0],
               movement_rank=rankings[(row['mode'],row['instrument'])][1]))
    return {'date': str(date), 'summaries': len(trades)}


def replay(start='', end='', symbols='', speed=10.0, run_id='', source_mode='live'):
    if source_mode not in ('live','synthetic'):
        raise ValueError('source_mode must be live or synthetic')
    if not 0 < speed <= 1000:
        raise ValueError('Replay speed must be in (0, 1000]')
    run_id = run_id or 'replay-' + uuid.uuid4().hex[:12]
    if not run_id.replace('-', '').isalnum():
        raise ValueError('Run ID must be alphanumeric with optional hyphens')
    r = redis_client()
    lock = r.lock('replay:active', timeout=3600, blocking_timeout=1)
    with lock:
        if not r.set('replay:used:' + run_id, '1', nx=True):
            raise ValueError('Run ID already used; choose a new run ID')
        where = "mode="+sql_literal(source_mode)
        if start:
            datetime.fromisoformat(start.replace('Z', '+00:00'))
            where += ' AND ts >= ' + sql_literal(start)
        else:
            where += " AND ts >= dateadd('m',-5,now())"
        if end:
            datetime.fromisoformat(end.replace('Z', '+00:00'))
            where += ' AND ts < ' + sql_literal(end)
        if symbols:
            where += ' AND instrument IN (' + ','.join(sql_literal(s.strip()) for s in symbols.split(',')) + ')'
        rows = query(f'SELECT * FROM market_events WHERE {where} ORDER BY ts,event_id LIMIT 100001')
        if not rows or len(rows) > 100000:
            raise ValueError('Replay requires 1–100000 events; narrow the interval')
        duration = (rows[-1]['event_ms'] - rows[0]['event_ms'])/1000/speed
        if duration > 3000:
            raise ValueError('Replay is limited to 50 minutes; increase speed or narrow interval')
        from market.common import producer as make_producer
        p = make_producer()
        admin = AdminClient({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP', 'localhost:19092')})
        prefix = 'market.replay.' + run_id
        for future in admin.create_topics([NewTopic(prefix + '.' + kind, 1, 1,
                     config={'retention.ms': '86400000'}) for kind in ('raw','normalized','indicators','alerts','quality')]).values():
            future.result(30)
        submit('replay', replay_run_id=run_id)
        started = time.monotonic()
        first = rows[0]['event_ms']
        count = 0
        try:
            for row in rows:
                pause = (row['event_ms'] - first)/1000/speed - (time.monotonic()-started)
                if pause > 0:
                    time.sleep(pause)
                event = {k: v for k, v in row.items() if k not in ('ts', 'persisted_ms')}
                event.update(event_id=identity(row['mode'],row['run_id'],row['event_id']),
                             mode='replay', run_id=run_id, published_ms=now_ms())
                publish(p, prefix + '.raw', event)
                count += 1
            # One partition per replay. Sentinel advances event time to close all windows;
            # it is filtered from market results and never fabricates a trade.
            sentinel = {k: v for k, v in rows[-1].items() if k not in ('ts', 'persisted_ms')}
            sentinel.update(event_id=run_id+'-watermark', instrument='__watermark__', mode='replay',
                            run_id=run_id, event_ms=rows[-1]['event_ms']+360000, published_ms=now_ms())
            publish(p, prefix + '.raw', sentinel)
            expected = len({(e['event_id'], e['mode'], e['run_id']) for e in rows})
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                saved = query(f"SELECT count() AS n FROM market_events WHERE run_id={sql_literal(run_id)} AND mode='replay'")[0]['n']
                if saved >= expected:
                    break
                time.sleep(2)
            else:
                raise TimeoutError('Replay records did not reach storage')
            # Allow final window outputs and alerts to drain before cancellation.
            from collections import defaultdict
            groups=defaultdict(list)
            hop_windows=set()
            expected_alerts=0
            for e in rows:
                if e['event_type']=='trade':
                    minute=e['event_ms']//60000
                    groups[(e['instrument'],e['source'],minute)].append(e)
                    hop_windows.update((e['instrument'],e['source'],minute-i) for i in range(5))
                elif 10000*(e['ask']-e['bid'])/((e['ask']+e['bid'])/2)>=float(os.getenv('SPREAD_BPS','30')):
                    expected_alerts+=1
            for trades in groups.values():
                trades.sort(key=lambda e:(e['event_ms'],identity(e['mode'],e['run_id'],e['event_id'])))
                expected_alerts+=int(abs(100*(trades[-1]['price']/trades[0]['price']-1))>=float(os.getenv('PRICE_CHANGE_PCT','1.5')))
                expected_alerts+=int(sum(e['quantity'] for e in trades)>=float(os.getenv('VOLUME_THRESHOLD','20000')))
            expected_windows=len(groups)
            deadline = time.monotonic()+120
            while time.monotonic() < deadline:
                candles = query(f"SELECT count() AS n FROM indicators WHERE run_id={sql_literal(run_id)} AND indicator_type='ohlc'")[0]['n']
                averages = query(f"SELECT count() AS n FROM indicators WHERE run_id={sql_literal(run_id)} AND indicator_type='sma5'")[0]['n']
                alerts_done = query(f"SELECT count() AS n FROM alert_events WHERE run_id={sql_literal(run_id)} AND status='processed'")[0]['n']
                if candles >= expected_windows and averages>=len(hop_windows) and alerts_done>=expected_alerts:
                    break
                time.sleep(2)
            else:
                raise TimeoutError('Replay final windows/alerts did not reach storage')
            result = dict(run_id=run_id, events=count, speed=speed, elapsed_seconds=time.monotonic()-started,
                          candles=candles, averages=averages, processed_alerts=alerts_done,status='completed')
            r.set('replay:result:' + run_id, json.dumps(result))
            return result
        finally:
            name = 'market-replay-' + run_id + '-analytics'
            for job in requests.get(REST + '/jobs/overview', timeout=10).json()['jobs']:
                if job['name'] == name and job['state'] == 'RUNNING':
                    requests.patch(REST + '/jobs/' + job['jid'], params={'mode': 'cancel'}, timeout=15).raise_for_status()
