import hashlib
import json
import logging
import os
import time
from datetime import datetime, timezone

import requests
import redis

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('market')
_heartbeat_warnings = {}


def now_ms():
    return time.time_ns() // 1_000_000


def identity(*parts):
    return hashlib.sha256('|'.join(map(str, parts)).encode()).hexdigest()[:32]


def redis_client():
    return redis.Redis.from_url(os.getenv('REDIS_URL', 'redis://localhost:6379'),
                                decode_responses=True,socket_timeout=3,socket_connect_timeout=3)


def producer():
    from confluent_kafka import Producer
    return Producer({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP', 'localhost:19092'),
                     'enable.idempotence': True, 'acks': 'all', 'delivery.timeout.ms': 30000})


def publish(p, topic, event):
    errors = []
    p.produce(topic, key=str(event.get('instrument', 'unknown')),
              value=json.dumps(event, allow_nan=False),
              on_delivery=lambda err, msg: errors.append(str(err)) if err else None)
    # Synchronous delivery is deliberate for the small demo and offset correctness.
    if p.flush(35) or errors:
        raise RuntimeError(f'Broker delivery failed: {errors}')


def sql_literal(value):
    if value is None:
        return 'null'
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, (int, float)):
        import math
        if not math.isfinite(value):
            raise ValueError('Non-finite SQL number')
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def query(sql):
    response = requests.get(os.getenv('QUESTDB_URL', 'http://localhost:9000') + '/exec',
                            params={'query': sql}, timeout=30)
    response.raise_for_status()
    data = response.json()
    if 'error' in data:
        raise RuntimeError(data['error'])
    cols = [c['name'] for c in data.get('columns', [])]
    return [dict(zip(cols, row)) for row in data.get('dataset', [])]


def timestamp(ms):
    return datetime.fromtimestamp(int(ms) / 1000, timezone.utc).isoformat(timespec='milliseconds')


def insert(table, row):
    if not table.replace('_', '').isalnum() or any(not k.replace('_', '').isalnum() for k in row):
        raise ValueError('Invalid SQL identifier')
    query(f'INSERT INTO {table} (' + ','.join(row) + ') VALUES (' +
          ','.join(sql_literal(v) for v in row.values()) + ')')


def heartbeat(service, **values):
    try:
        r = redis_client()
        r.hset('health:' + service, mapping={'at': now_ms(), **values})
        r.expire('health:' + service, 120)
        return True
    except redis.RedisError:
        # Telemetry loss must not restart the feed or disrupt broker collection.
        if now_ms()-_heartbeat_warnings.get(service,0)>30000:
            log.warning('Heartbeat store unavailable for %s',service)
            _heartbeat_warnings[service]=now_ms()
        return False


def retry_forever(fn, service):
    delay = 1
    while True:
        try:
            fn()
            delay = 1
        except KeyboardInterrupt:
            return
        except Exception as exc:
            if service == 'collector':
                heartbeat('collector', state='disconnected')
            # Never include provider connection URLs/tokens in logs.
            log.error('%s failed (%s); retrying in %ss', service, type(exc).__name__, delay)
            time.sleep(delay)
            delay = min(delay * 2, 30)
