"""Opt-in tests against an isolated Redis instance (never the application DB)."""
import asyncio
import json
import os
import subprocess
import sys
import time

import pytest
import redis
from websockets.asyncio.client import connect

from market.contracts import validate
from market.storage import PUBLISH_ALERT, trim_acknowledged

pytestmark=pytest.mark.skipif(not os.getenv('REDIS_TEST_URL'),reason='Set REDIS_TEST_URL to an isolated Redis instance')


def client():
    return redis.Redis.from_url(os.environ['REDIS_TEST_URL'],decode_responses=True)


def test_alert_publish_is_atomic_and_pending_entries_are_protected():
    r=client()
    stream='test:alerts'
    seen='test:published'
    r.delete(stream,seen)
    r.xgroup_create(stream,'persist',id='0',mkstream=True)
    first=r.eval(PUBLISH_ALERT,2,stream,seen,json.dumps({'alert_id':'same'}))
    assert r.eval(PUBLISH_ALERT,2,stream,seen,'{}')=='duplicate'
    assert r.xlen(stream)==1
    rows=r.xreadgroup('persist','first',{stream:'>'},count=1)
    assert rows[0][1][0][0]==first
    assert r.xpending(stream,'persist')['pending']==1
    claimed=r.xautoclaim(stream,'persist','recovery',0,'0-0',count=10)
    assert claimed[1][0][0]==first
    r.xack(stream,'persist',first)
    assert r.xpending(stream,'persist')['pending']==0
    r.delete(stream,seen)
    r.xadd(stream,{'payload':'old'},id='1000-0')
    r.xadd(stream,{'payload':'pending'},id='1001-0')
    r.xgroup_create(stream,'persist',id='0')
    r.xreadgroup('persist','worker',{stream:'>'},count=2)
    r.xack(stream,'persist','1000-0')
    trim_acknowledged(r,stream)
    assert r.xrange(stream)==[('1001-0',{'payload':'pending'})]
    r.delete(stream)


def test_synthetic_websocket_sends_valid_market_events():
    env={**os.environ,'REDIS_URL':os.environ['REDIS_TEST_URL'],'EVENTS_PER_SECOND':'10'}
    child=subprocess.Popen([sys.executable,'-m','market','feed'],env=env,
                           stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    async def receive():
        for _ in range(30):
            try:
                async with connect('ws://localhost:8765') as ws:
                    events=[validate(json.loads(await asyncio.wait_for(ws.recv(),5))) for _ in range(5)]
                    assert len({e['event_id'] for e in events})==5
                    assert {e['mode'] for e in events}=={'synthetic'}
                    return
            except OSError:
                await asyncio.sleep(.2)
        raise AssertionError('Synthetic WebSocket did not start')
    try:
        asyncio.run(receive())
    finally:
        child.terminate()
        child.wait(timeout=10)
