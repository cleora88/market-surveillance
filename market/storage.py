import json
import os
import time

from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic
from redis.exceptions import ResponseError

from market.common import heartbeat, identity, insert, log, now_ms, query, redis_client, timestamp

EVENT_SCHEMA = '''event_id SYMBOL, event_type SYMBOL, event_ms LONG, ingested_ms LONG,
 published_ms LONG, instrument SYMBOL, price DOUBLE, quantity DOUBLE, bid DOUBLE, ask DOUBLE,
 currency SYMBOL, source SYMBOL, mode SYMBOL, run_id SYMBOL, feed_delay SYMBOL, schema_version INT,
 persisted_ms LONG'''
SCHEMAS = {
    'market_events': (EVENT_SCHEMA, 'event_id,mode,run_id'),
    'indicators': ('''record_id SYMBOL,instrument SYMBOL,mode SYMBOL,run_id SYMBOL,source SYMBOL,
      window_ms LONG,end_ms LONG,indicator_type SYMBOL,open_price DOUBLE,high DOUBLE,low DOUBLE,
      close_price DOUBLE,volume DOUBLE,trade_count LONG,average_price DOUBLE,change_pct DOUBLE,
      processed_ms LONG,vwap DOUBLE,volume_baseline DOUBLE,relative_volume DOUBLE,baseline_count LONG''', 'record_id,mode,run_id'),
    'quality_events': ('''event_id SYMBOL,instrument SYMBOL,mode SYMBOL,run_id SYMBOL,source SYMBOL,
      event_ms LONG,reason SYMBOL,observed_ms LONG''', 'event_id,mode,run_id,reason'),
    'alert_events': ('''alert_id SYMBOL,instrument SYMBOL,mode SYMBOL,run_id SYMBOL,source SYMBOL,
      event_ms LONG,rule_id SYMBOL,severity SYMBOL,observed_value DOUBLE,threshold_value DOUBLE,
      reference_value DOUBLE,created_ms LONG,status SYMBOL,handled_ms LONG''', 'alert_id,mode,run_id,status'),
    'operational_samples': ('''service SYMBOL,metric SYMBOL,value DOUBLE,unit SYMBOL,
      mode SYMBOL,run_id SYMBOL''', 'service,metric,mode,run_id'),
    'daily_summaries': ('''record_id SYMBOL,instrument SYMBOL,mode SYMBOL,run_id SYMBOL,
      market_date SYMBOL,timezone SYMBOL,open_price DOUBLE,close_price DOUBLE,change_pct DOUBLE,
      alert_count LONG,quality_count LONG,trade_count LONG,generated_ms LONG,
      volume DOUBLE,vwap DOUBLE,volume_rank LONG,movement_rank LONG''', 'record_id'),
    'quarantine': ('''event_id SYMBOL,instrument SYMBOL,mode SYMBOL,run_id SYMBOL,
      reason STRING,raw STRING,observed_ms LONG''', 'event_id,mode,run_id'),
}


def bootstrap():
    for _ in range(90):
        try:
            query('SELECT 1')
            break
        except Exception:
            time.sleep(2)
    else:
        raise RuntimeError('QuestDB unavailable')
    for table, (schema, keys) in SCHEMAS.items():
        query(f'CREATE TABLE IF NOT EXISTS {table} (ts TIMESTAMP,{schema}) '
              f'TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts,{keys})')
        # Additive migrations preserve existing rows and persistent volumes.
        existing_columns = {c['column'] for c in query(f"SELECT * FROM table_columns('{table}')")}
        for definition in schema.split(','):
            name, kind = definition.strip().split()
            if name not in existing_columns:
                query(f'ALTER TABLE {table} ADD COLUMN {name} {kind}')
    topics = ['market.quarantine'] + [f'market.{channel}.{kind}'
              for channel in ('live', 'replay')
              for kind in ('raw', 'normalized', 'indicators', 'alerts', 'quality')]
    admin = AdminClient({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP', 'localhost:19092')})
    existing = admin.list_topics(timeout=20).topics
    missing = [NewTopic(t, num_partitions=1, replication_factor=1,
                        config={'retention.ms': '604800000'}) for t in topics if t not in existing]
    jobs = admin.create_topics(missing) if missing else {}
    for topic, future in jobs.items():
        future.result(30)
        log.info('Created %s', topic)
    r = redis_client()
    for channel in ('live', 'replay'):
        try:
            r.xgroup_create('alerts:' + channel, 'persist', id='0', mkstream=True)
        except ResponseError as exc:
            if 'BUSYGROUP' not in str(exc):
                raise
    log.info('Bootstrap complete')


def persist(table, event, time_field):
    columns = {c.strip().split()[0] for c in SCHEMAS[table][0].split(',')}
    row = {k: v for k, v in event.items() if k in columns}
    row['ts'] = timestamp(event[time_field])
    insert(table, row)


PUBLISH_ALERT = '''
if redis.call('EXISTS',KEYS[2])==1 then return 'duplicate' end
if redis.call('XLEN',KEYS[1])>100000 then return redis.error_reply('alert backlog limit') end
local id=redis.call('XADD',KEYS[1],'*','payload',ARGV[1])
redis.call('SET',KEYS[2],id,'EX',604800)
return id
'''


def process_message(topic, event, r):
    kind = topic.split('.')[-1]
    if kind == 'normalized':
        persist('market_events', {**event, 'persisted_ms': now_ms()}, 'event_ms')
    elif kind == 'indicators':
        persist('indicators', event, 'end_ms')
    elif kind == 'quality':
        persist('quality_events', event, 'event_ms')
    elif kind == 'quarantine':
        persist('quarantine', event, 'observed_ms')
    elif kind == 'alerts':
        channel = 'replay' if event['mode'] == 'replay' else 'live'
        key = 'alert-published:' + identity(event['alert_id'], event['mode'], event['run_id'])
        r.eval(PUBLISH_ALERT, 2, 'alerts:' + channel, key, json.dumps(event))


def sinks():
    c = Consumer({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP', 'localhost:19092'),
                  'group.id': 'durable-sinks-v1', 'auto.offset.reset': 'earliest',
                  'topic.metadata.refresh.interval.ms': 1000,
                  'enable.auto.commit': False, 'max.poll.interval.ms': 300000})
    c.subscribe(['^market[.](live|replay)([.][a-zA-Z0-9-]+)?[.](normalized|indicators|quality|alerts)$',
                 'market.quarantine'])
    r = redis_client()
    count = 0
    try:
        while True:
            msg = c.poll(1)
            if msg is not None:
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                process_message(msg.topic(), json.loads(msg.value()), r)
                c.commit(message=msg, asynchronous=False)
                count += 1
            heartbeat('sinks', persisted=count)
    finally:
        c.close()


def handle_alert(payload):
    event = json.loads(payload)
    # Both rows have stable timestamps and keys across retries.
    persist('alert_events', {**event, 'status': 'created', 'handled_ms': None}, 'created_ms')
    persist('alert_events', {**event, 'status': 'processed', 'handled_ms': now_ms()}, 'created_ms')


def trim_acknowledged(r, stream):
    pending = r.xpending(stream, 'persist')
    groups = r.xinfo_groups(stream)
    boundary = pending['min'] if pending['pending'] else groups[0]['last-delivered-id']
    cutoff = str(now_ms() - 86400000) + '-0'
    key = lambda x: tuple(map(int, x.split('-')))
    safe = min(boundary, cutoff, key=key)
    if safe != '0-0':
        r.xtrim(stream, minid=safe, approximate=False)


def alerts():
    r = redis_client()
    consumer = 'worker-' + str(os.getpid())
    count = 0
    while True:
        for channel in ('live', 'replay'):
            stream = 'alerts:' + channel
            _, claimed, _ = r.xautoclaim(stream, 'persist', consumer, min_idle_time=30000,
                                        start_id='0-0', count=50)
            fresh = r.xreadgroup('persist', consumer, {stream: '>'}, count=50, block=500)
            entries = list(claimed) + [entry for _, batch in fresh for entry in batch]
            for entry_id, fields in entries:
                handle_alert(fields['payload'])
                r.xack(stream, 'persist', entry_id)
                count += 1
            trim_acknowledged(r, stream)
        heartbeat('alerts', processed=count)
