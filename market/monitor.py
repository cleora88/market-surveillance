import os
import time

import requests

from market.common import heartbeat, insert, now_ms, query, redis_client, timestamp


def feed_status(state, at_ms):
    """No messages is waiting, not a disconnected socket or an open-market claim."""
    if not state or at_ms-int(state.get('at', 0)) > 60000:
        return 0
    if state.get('state') == 'disconnected':
        return 0
    if state.get('state') == 'connecting':
        return 3
    last = int(state.get('last_trade_ms', 0))
    return 1 if last and at_ms-last < 30000 else 2


def broker_backlog():
    from confluent_kafka import Consumer, TopicPartition
    consumer = Consumer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','localhost:19092'),
                         'group.id':'durable-sinks-v1','enable.auto.commit':False})
    try:
        parts = [TopicPartition('market.live.'+kind, 0) for kind in
                 ('normalized','indicators','quality','alerts')]
        offsets = consumer.committed(parts, timeout=5)
        lag = 0
        for part in offsets:
            low, high = consumer.get_watermark_offsets(part, timeout=5)
            lag += max(0, high-max(low, part.offset if part.offset >= 0 else low))
        sample('redpanda', 'live_sink_backlog', lag)
        _, high = consumer.get_watermark_offsets(TopicPartition('market.live.raw',0), timeout=5)
        sample('redpanda', 'raw_log_end_offset', high)
        r = redis_client()
        previous = r.hgetall('monitor:raw-offset')
        at = now_ms()
        if previous and at > int(previous['at']):
            sample('redpanda', 'raw_events_per_second',
                   max(0, high-int(previous['offset']))*1000/(at-int(previous['at'])), 'events/s')
        r.hset('monitor:raw-offset', mapping={'at':at,'offset':high})
        sample('redpanda', 'backlog_probe_failed', 0)
    finally:
        consumer.close()


def sample(service, metric, value, unit='count', mode='system', run_id='system'):
    insert('operational_samples', dict(ts=timestamp(now_ms()), service=service, metric=metric,
           value=float(value), unit=unit, mode=mode, run_id=run_id))


def snapshot():
    r = redis_client()
    services = ['collector', 'sinks', 'alerts']
    if os.getenv('FEED_MODE') != 'finnhub':
        services.append('feed')
    for service in services:
        state = r.hgetall('health:' + service)
        age = (now_ms() - int(state.get('at', 0))) / 1000 if state else 9999
        sample(service, 'heartbeat_age_seconds', age, 'seconds')
    sample('collector', 'feed_status', feed_status(r.hgetall('health:collector'), now_ms()))
    try:
        broker_backlog()
    except Exception:
        # Unknown lag is not zero; retain a visible telemetry failure measurement.
        sample('redpanda', 'backlog_probe_failed', 1)
    try:
        jobs = requests.get(os.getenv('FLINK_REST', 'http://jobmanager:8081') + '/jobs/overview', timeout=5).json()['jobs']
        sample('flink', 'running_jobs', sum(j['state'] == 'RUNNING' for j in jobs))
    except requests.RequestException:
        sample('flink', 'running_jobs', 0)
    for channel in ('live', 'replay'):
        sample('redis', 'pending_alerts', r.xpending('alerts:' + channel, 'persist')['pending'], mode=channel)
        sample('redis', 'stream_length', r.xlen('alerts:' + channel), mode=channel)
    rows = query('''SELECT mode,run_id,count() AS events,
      avg(ingested_ms-event_ms) AS event_age_ms,
      avg(persisted_ms-published_ms) AS processing_delay_ms
      FROM market_events WHERE persisted_ms > '''+str(now_ms()-30000)+''' GROUP BY mode,run_id''')
    for mode in ('live', 'replay'):
        if not any(row['mode']==mode for row in rows):
            sample('pipeline','events_per_second',0,'events/s',mode)
    for row in rows:
        sample('pipeline', 'events_per_second', row['events'] / 30, 'events/s', row['mode'], row['run_id'])
        sample('pipeline', 'event_age_ms', row['event_age_ms'], 'ms', row['mode'], row['run_id'])
        if row['processing_delay_ms'] is not None:
            sample('pipeline', 'processing_delay_ms', row['processing_delay_ms'], 'ms', row['mode'], row['run_id'])
    heartbeat('monitor')


def main():
    while True:
        snapshot()
        time.sleep(10)
