import os
import time

import requests

from market.common import heartbeat, insert, now_ms, query, redis_client, timestamp


def sample(service, metric, value, unit='count', mode='system', run_id='system'):
    insert('operational_samples', dict(ts=timestamp(now_ms()), service=service, metric=metric,
           value=float(value), unit=unit, mode=mode, run_id=run_id))


def snapshot():
    r = redis_client()
    for service in ('collector', 'sinks', 'alerts', 'feed'):
        state = r.hgetall('health:' + service)
        age = (now_ms() - int(state.get('at', 0))) / 1000 if state else 9999
        sample(service, 'heartbeat_age_seconds', age, 'seconds')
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
