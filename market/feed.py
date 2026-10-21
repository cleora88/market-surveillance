import asyncio
import json
import os
import random
import uuid

from websockets.asyncio.server import serve

from market.common import heartbeat, now_ms


class SyntheticMarket:
    def __init__(self, seed=42, run_id=None):
        self.rng = random.Random(seed)
        self.run_id = run_id or 'synthetic-' + uuid.uuid4().hex[:10]
        self.symbols = os.getenv('SYMBOLS', 'AAPL,MSFT,NVDA,AMZN,GOOGL').split(',')
        self.prices = {s: 100 + i * 40 for i, s in enumerate(self.symbols)}
        self.sequence = 0

    def next(self, at=None):
        self.sequence += 1
        n = self.sequence
        s = self.symbols[(n - 1) % len(self.symbols)]
        price = self.prices[s] * (1 + self.rng.uniform(-0.0005, 0.0005))
        if n % 251 == 0:
            price *= 1.04  # Deterministic incident, not random demonstration luck.
        self.prices[s] = round(price, 4)
        quote = n % 3 == 0
        spread = 0.012 if n % 183 == 0 else 0.0004
        return dict(schema_version=1, event_id=f'{self.run_id}-{n}',
                    event_type='quote' if quote else 'trade', event_ms=at or now_ms(),
                    instrument=s, price=None if quote else round(price, 4),
                    quantity=None if quote else (30000 if n % 211 == 0 else self.rng.randint(1, 200)),
                    bid=round(price * (1 - spread), 4) if quote else None,
                    ask=round(price * (1 + spread), 4) if quote else None,
                    currency='USD', source='synthetic-equities', mode='synthetic',
                    run_id=self.run_id, feed_delay='synthetic')


async def run():
    clients = set()
    async def handler(ws):
        clients.add(ws)
        try:
            await ws.wait_closed()
        finally:
            clients.discard(ws)
    market = SyntheticMarket()
    rate = max(1, min(2000, int(os.getenv('EVENTS_PER_SECOND', '10'))))
    async with serve(handler, '0.0.0.0', 8765):
        while True:
            payload = json.dumps(market.next())
            for ws in list(clients):
                try:
                    await ws.send(payload)
                except Exception:
                    clients.discard(ws)
            if market.sequence % rate == 0:
                await asyncio.to_thread(heartbeat, 'feed', sent=market.sequence,run_id=market.run_id)
            await asyncio.sleep(1 / rate)


def main():
    asyncio.run(run())
