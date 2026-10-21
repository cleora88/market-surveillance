"""Opt-in collector test against Redpanda plus an isolated Redis instance."""
import asyncio
import json
import os
import subprocess
import sys
import time
import uuid

import pytest
from confluent_kafka import Consumer, TopicPartition
from websockets.asyncio.server import serve

from market.common import now_ms

pytestmark=pytest.mark.skipif(not os.getenv('KAFKA_TEST_BOOTSTRAP') or not os.getenv('REDIS_TEST_URL'),
                            reason='Requires Redpanda and an isolated Redis test server')


def test_collector_reconnects_and_quarantines_invalid_payloads():
    run='collector-test-'+uuid.uuid4().hex[:10]
    c=Consumer({'bootstrap.servers':os.environ['KAFKA_TEST_BOOTSTRAP'],
                'group.id':run,'enable.auto.commit':False})
    partitions=[]
    for topic in ('market.live.raw','market.quarantine'):
        _,high=c.get_watermark_offsets(TopicPartition(topic,0),timeout=10)
        partitions.append(TopicPartition(topic,0,high))
    c.assign(partitions)
    event=dict(event_id=run+'-first',event_type='trade',event_ms=now_ms(),instrument='TESTCOLLECTOR',
               currency='USD',source='collector-test',mode='synthetic',run_id=run,price=100,quantity=1)
    count=0
    async def exercise():
        nonlocal count
        async def handler(ws):
            nonlocal count
            count+=1
            if count==1:
                await ws.send(json.dumps(event))
                await ws.close()
            else:
                await ws.send(json.dumps({'malformed':run}))
                await ws.send(json.dumps({**event,'event_id':run+'-second'}))
                await ws.wait_closed()
        async with serve(handler,'127.0.0.1',9876):
            env={**os.environ,'FEED_MODE':'synthetic','SYNTHETIC_URL':'ws://127.0.0.1:9876',
                 'KAFKA_BOOTSTRAP':os.environ['KAFKA_TEST_BOOTSTRAP'],
                 'REDIS_URL':os.environ['REDIS_TEST_URL']}
            child=subprocess.Popen([sys.executable,'-m','market','collector'],env=env,
                                   stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            received=set()
            quarantined=False
            try:
                deadline=time.monotonic()+40
                while time.monotonic()<deadline:
                    msg=await asyncio.to_thread(c.poll,.2)
                    if msg and not msg.error():
                        payload=json.loads(msg.value())
                        if payload.get('run_id')==run:
                            received.add(payload['event_id'])
                        if msg.topic()=='market.quarantine' and run in payload.get('raw',''):
                            quarantined=True
                    if len(received)==2 and quarantined:
                        break
                assert received=={run+'-first',run+'-second'}
                assert quarantined
                assert count>=2
            finally:
                child.terminate();child.wait(timeout=10)
    try:
        asyncio.run(exercise())
    finally:
        c.close()
