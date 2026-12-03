"""Flink SQL Gateway submission. All market analytics execute in Flink SQL."""
import json
import os
import time
from pathlib import Path

import requests

from market.common import log, redis_client

GATEWAY = os.getenv('FLINK_GATEWAY', 'http://localhost:8083')
REST = os.getenv('FLINK_REST', 'http://localhost:8081')


def kafka_table(name, columns, topic, channel, source=False):
    options = {'connector': 'kafka', 'topic': topic,
               'properties.bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP', 'localhost:19092'),
               'format': 'json'}
    if source:
        options.update({'properties.group.id': 'flink-' + channel,
                        'scan.startup.mode': 'earliest-offset', 'json.ignore-parse-errors': 'false'})
    else:
        options['sink.delivery-guarantee'] = 'at-least-once'
    return f'CREATE TABLE {name} ({columns}) WITH (' + ','.join(
        f"'{k}'='{v}'" for k, v in options.items()) + ')'


EVENT_COLS = '''schema_version INT, event_id STRING, event_type STRING, event_ms BIGINT,
    ingested_ms BIGINT, published_ms BIGINT, instrument STRING, price DOUBLE, quantity DOUBLE,
    bid DOUBLE, ask DOUBLE, currency STRING, source STRING, mode STRING, run_id STRING, feed_delay STRING'''
IND_COLS = '''record_id STRING, instrument STRING, mode STRING, run_id STRING, source STRING,
    window_ms BIGINT, end_ms BIGINT, indicator_type STRING, open_price DOUBLE, high DOUBLE,
    low DOUBLE, close_price DOUBLE, volume DOUBLE, trade_count BIGINT, average_price DOUBLE,
    change_pct DOUBLE, processed_ms BIGINT, vwap DOUBLE, volume_baseline DOUBLE,
    relative_volume DOUBLE, baseline_count BIGINT'''
ALERT_COLS = '''alert_id STRING, instrument STRING, mode STRING, run_id STRING, source STRING,
    event_ms BIGINT, rule_id STRING, severity STRING, observed_value DOUBLE, threshold_value DOUBLE,
    reference_value DOUBLE, created_ms BIGINT'''
QUALITY_COLS = '''event_id STRING, instrument STRING, mode STRING, run_id STRING, source STRING,
    event_ms BIGINT, reason STRING, observed_ms BIGINT'''


def statements(channel='live', replay_run_id=None):
    if channel not in ('live', 'replay'):
        raise ValueError('Invalid channel')
    if replay_run_id and not replay_run_id.replace('-', '').isalnum():
        raise ValueError('Invalid replay run ID')
    prefix = 'market.' + channel + ('.' + replay_run_id if replay_run_id else '')
    price_threshold = float(os.getenv('PRICE_CHANGE_PCT', '1.5'))
    spread_threshold = float(os.getenv('SPREAD_BPS', '30'))
    volume_threshold = float(os.getenv('VOLUME_THRESHOLD', '20000'))
    relative_threshold = float(os.getenv('RELATIVE_VOLUME_THRESHOLD', '3'))
    for x in (price_threshold, spread_threshold, volume_threshold, relative_threshold):
        if not 0 < x < 1e12:
            raise ValueError('Threshold must be positive and finite')
    ddl = [
        "SET 'execution.target' = 'remote'",
        "SET 'rest.address' = 'jobmanager'",
        "SET 'parallelism.default' = '1'",
        "SET 'table.local-time-zone' = 'UTC'",
        f"SET 'pipeline.name' = 'market-{channel}{('-' + replay_run_id) if replay_run_id else ''}-analytics'",
        "SET 'execution.checkpointing.interval' = '15s'",
        "SET 'state.checkpoints.dir' = 'file:///checkpoints'",
        "SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION'",
        "SET 'table.exec.source.idle-timeout' = '10s'",
        "SET 'table.exec.state.ttl' = '24h'",
        kafka_table('raw_events', EVENT_COLS + ", event_time AS TO_TIMESTAMP_LTZ(event_ms, 3), "
                    "processing_time AS PROCTIME(), WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND",
                    prefix + '.raw', channel, True),
        kafka_table('normalized_out', EVENT_COLS, prefix + '.normalized', channel),
        kafka_table('indicators_out', IND_COLS, prefix + '.indicators', channel),
        kafka_table('alerts_out', ALERT_COLS, prefix + '.alerts', channel),
        kafka_table('quality_out', QUALITY_COLS, prefix + '.quality', channel),
        '''CREATE TEMPORARY VIEW deduplicated AS SELECT * FROM (
             SELECT *, ROW_NUMBER() OVER (PARTITION BY mode, run_id, event_id
               ORDER BY processing_time ASC) AS duplicate_rank FROM raw_events
           ) WHERE duplicate_rank = 1''',
        '''CREATE TEMPORARY VIEW accepted AS SELECT * FROM deduplicated
           WHERE (CURRENT_WATERMARK(event_time) IS NULL OR event_time > CURRENT_WATERMARK(event_time))
           AND instrument <> '__watermark__'
           AND ((event_type='trade' AND price>0 AND quantity>=0)
             OR (event_type='quote' AND bid>0 AND ask>=bid))''',
        '''CREATE TEMPORARY VIEW trade_windows AS
           SELECT * FROM TABLE(TUMBLE(TABLE accepted, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
           WHERE event_type='trade' ''',
        """CREATE TEMPORARY VIEW window_stats AS
           SELECT instrument, mode, run_id, source, window_start, window_end, window_time,
             MAX(price) AS high, MIN(price) AS low, SUM(quantity) AS volume,
             COUNT(*) AS trade_count, AVG(price) AS average_price,
             SUM(price*quantity)/NULLIF(SUM(quantity),0) AS vwap,
             MIN(CONCAT(LPAD(CAST(event_ms AS STRING),20,'0'), RPAD(event_id,256,' '),CAST(price AS STRING))) AS first_trade,
             MAX(CONCAT(LPAD(CAST(event_ms AS STRING),20,'0'), RPAD(event_id,256,' '),CAST(price AS STRING))) AS last_trade
           FROM trade_windows GROUP BY instrument, mode, run_id, source, window_start, window_end, window_time""",
        """CREATE TEMPORARY VIEW candles AS
           SELECT *, CAST(SUBSTRING(first_trade,277) AS DOUBLE) AS open_price,
             CAST(SUBSTRING(last_trade,277) AS DOUBLE) AS close_price,
             100.0*(CAST(SUBSTRING(last_trade,277) AS DOUBLE)-CAST(SUBSTRING(first_trade,277) AS DOUBLE))
                /CAST(SUBSTRING(first_trade,277) AS DOUBLE) AS change_pct
           FROM window_stats""",
        """CREATE TEMPORARY VIEW volume_history AS
           SELECT *, SUM(volume) OVER w - volume AS preceding_volume,
             COUNT(*) OVER w - 1 AS baseline_count
           FROM candles WINDOW w AS (PARTITION BY instrument,mode,run_id,source
             ORDER BY window_time ROWS BETWEEN 5 PRECEDING AND CURRENT ROW)""",
        """CREATE TEMPORARY VIEW enriched_candles AS
           SELECT *, preceding_volume/NULLIF(CAST(baseline_count AS DOUBLE),0) AS volume_baseline,
             CASE WHEN baseline_count>=3 AND preceding_volume>0
               THEN volume*baseline_count/preceding_volume ELSE CAST(NULL AS DOUBLE) END AS relative_volume
           FROM volume_history""",
    ]
    fields = ','.join(c.strip().split()[0] for c in EVENT_COLS.split(','))
    ms = lambda col: f'CAST(UNIX_TIMESTAMP(CAST({col} AS STRING))*1000 AS BIGINT)'
    current_ms = 'CAST(UNIX_TIMESTAMP()*1000 AS BIGINT)'
    candle_key = "MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'ohlc'))"
    insertions = [
        f'INSERT INTO normalized_out SELECT {fields} FROM accepted',
        f'''INSERT INTO quality_out SELECT event_id,instrument,mode,run_id,source,event_ms,
             CASE WHEN event_time <= CURRENT_WATERMARK(event_time) THEN 'late_event'
                  WHEN event_type='quote' AND ask<bid THEN 'crossed_quote'
                  ELSE 'invalid_value' END, {current_ms}
           FROM deduplicated WHERE instrument <> '__watermark__' AND
             (event_time <= CURRENT_WATERMARK(event_time) OR
              NOT ((event_type='trade' AND price>0 AND quantity>=0) OR
                   (event_type='quote' AND bid>0 AND ask>=bid)))''',
        f'''INSERT INTO indicators_out SELECT {candle_key},instrument,mode,run_id,source,
             {ms('window_start')},{ms('window_end')},'ohlc',open_price,high,low,close_price,
             volume,trade_count,average_price,change_pct,{current_ms},vwap,volume_baseline,
             relative_volume,baseline_count FROM enriched_candles''',
        f'''INSERT INTO indicators_out SELECT
             MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'sma5')),
             instrument,mode,run_id,source,{ms('window_start')},{ms('window_end')},'sma5',
             CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),
             SUM(quantity),COUNT(*),AVG(price),CAST(NULL AS DOUBLE),{current_ms},
             SUM(price*quantity)/NULLIF(SUM(quantity),0),CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),CAST(NULL AS BIGINT)
           FROM TABLE(HOP(TABLE accepted, DESCRIPTOR(event_time), INTERVAL '1' MINUTE, INTERVAL '5' MINUTE))
           WHERE event_type='trade' GROUP BY instrument,mode,run_id,source,window_start,window_end''',
        f'''INSERT INTO alerts_out SELECT
             MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'price-v1')),
             instrument,mode,run_id,source,{ms('window_end')},'price-change-v1',
             CASE WHEN ABS(change_pct)>={price_threshold*2} THEN 'critical' ELSE 'warning' END,
             ABS(change_pct),CAST({price_threshold} AS DOUBLE),open_price,{current_ms}
           FROM candles WHERE ABS(change_pct)>={price_threshold}''',
        f'''INSERT INTO alerts_out SELECT
             MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'volume-v1')),
             instrument,mode,run_id,source,{ms('window_end')},'volume-v1','warning',
             volume,CAST({volume_threshold} AS DOUBLE),CAST(NULL AS DOUBLE),{current_ms}
           FROM candles WHERE volume>={volume_threshold}''',
        f'''INSERT INTO alerts_out SELECT
             MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'relative-volume-v1')),
             instrument,mode,run_id,source,{ms('window_end')},'relative-volume-v1','warning',
             relative_volume,CAST({relative_threshold} AS DOUBLE),volume_baseline,{current_ms}
           FROM enriched_candles WHERE relative_volume>={relative_threshold}''',
        f'''INSERT INTO alerts_out SELECT MD5(CONCAT(event_id,mode,run_id,'spread-v1')),
             instrument,mode,run_id,source,event_ms,'spread-v1','warning',
             10000.0*(ask-bid)/((ask+bid)/2),CAST({spread_threshold} AS DOUBLE),
             (ask+bid)/2,{current_ms} FROM accepted WHERE event_type='quote'
             AND 10000.0*(ask-bid)/((ask+bid)/2)>={spread_threshold}''',
    ]
    return ddl + ['EXECUTE STATEMENT SET BEGIN\n' + ';\n'.join(insertions) + ';\nEND']


def request(method, path, **kwargs):
    r = requests.request(method, GATEWAY + path, timeout=60, **kwargs)
    if not r.ok:
        raise RuntimeError(f'Flink SQL Gateway HTTP {r.status_code}: {r.text[:12000]}')
    return r.json() if r.content else {}


def execute(session, statement):
    op = request('POST', f'/v1/sessions/{session}/statements', json={'statement': statement})['operationHandle']
    path = f'/v1/sessions/{session}/operations/{op}'
    for _ in range(180):
        status = request('GET', path + '/status')['status']
        if status == 'FINISHED':
            return request('GET', path + '/result/0')
        if status in ('ERROR', 'CANCELED', 'CLOSED'):
            detail = request('GET', path + '/result/0')
            raise RuntimeError(f'Flink SQL {status}: {json.dumps(detail)[:10000]}')
        time.sleep(1)
    raise TimeoutError('Flink SQL operation exceeded 180 seconds')


def submit(channel='live', force=False, replay_run_id=None):
    r = redis_client()
    lock = r.lock('flink-submit:' + channel, timeout=600)
    if not lock.acquire(blocking=channel=='replay', blocking_timeout=600 if channel=='replay' else None):
        return {'status':'submission_in_progress'}
    try:
        jobs = requests.get(REST + '/jobs/overview', timeout=15).json().get('jobs', [])
        name = f"market-{channel}{('-' + replay_run_id) if replay_run_id else ''}-analytics"
        running = [j for j in jobs if j['name'] == name and j['state'] in ('RUNNING', 'CREATED', 'RESTARTING')]
        if running and not force:
            return {'status': 'already_running', 'jobs': running}
        if running:
            raise ValueError('Cancel existing job explicitly before force resubmission')
        session = request('POST', '/v1/sessions', json={'sessionName': name})['sessionHandle']
        try:
            result = None
            for statement in statements(channel, replay_run_id):
                result = execute(session, statement)
            r.set('flink-session:' + channel, session)
            log.info('Submitted %s: %s', name, result)
            return result
        except Exception:
            request('DELETE', '/v1/sessions/' + session)
            raise
    finally:
        lock.release()


def export_sql():
    root = Path('sql')
    root.mkdir(exist_ok=True)
    for channel in ('live', 'replay'):
        (root / f'{channel}.sql').write_text(';\n\n'.join(statements(channel)) + ';\n', encoding='utf-8')
