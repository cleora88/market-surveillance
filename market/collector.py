import asyncio
import json
import os
import re
import uuid

from websockets.asyncio.client import connect

from market.common import heartbeat, identity, log, now_ms, producer, publish
from market.contracts import InvalidEvent, finnhub_events, validate


async def collect():
    mode = os.getenv('FEED_MODE', 'synthetic')
    if mode not in ('synthetic', 'finnhub'):
        raise ValueError('FEED_MODE must be synthetic or finnhub')
    token = os.getenv('FINNHUB_API_KEY', '')
    if mode == 'finnhub' and not token:
        raise ValueError('FINNHUB_API_KEY is required for live mode')
    url = ('wss://ws.finnhub.io?token=' + token if mode == 'finnhub'
           else os.getenv('SYNTHETIC_URL', 'ws://localhost:8765'))
    p = producer()
    session = 'live-' + uuid.uuid4().hex[:10]
    async with connect(url, ping_interval=20, ping_timeout=20, close_timeout=5) as ws:
        if mode == 'finnhub':
            for symbol in os.getenv('SYMBOLS', 'AAPL,MSFT,NVDA,AMZN,GOOGL').split(','):
                symbol = symbol.strip()
                if not re.fullmatch(r'[A-Z][A-Z0-9.-]{0,14}', symbol):
                    raise ValueError('Configure US equity ticker symbols only')
                await ws.send(json.dumps({'type': 'subscribe', 'symbol': symbol}))
        log.info('WebSocket connected: mode=%s', mode)
        count = 0
        while True:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=10)
            except asyncio.TimeoutError:
                heartbeat('collector', received=count, state='connected_waiting')
                continue
            try:
                message = json.loads(raw)
                events = finnhub_events(message, session) if mode == 'finnhub' else [message]
                for event in events:
                    event['ingested_ms'] = event['published_ms'] = now_ms()
                    publish(p, 'market.live.raw', validate(event))
                    count += 1
                    if count % 100 == 0:
                        log.info('Published %s market events to Redpanda (%s)', count, mode)
            except (InvalidEvent, ValueError, KeyError, TypeError) as exc:
                # Quarantine is data; it must not swallow transport failures.
                publish(p, 'market.quarantine', {'event_id': identity(str(raw)),
                        'instrument': 'unknown', 'reason': str(exc)[:120],
                        'raw': str(raw)[:16000], 'observed_ms': now_ms(),
                        'mode': 'live' if mode == 'finnhub' else 'synthetic', 'run_id': session})
            heartbeat('collector', received=count, state='connected')


def main():
    asyncio.run(collect())
