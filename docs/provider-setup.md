# Real stock data: Finnhub adapter

The code supports Finnhub equity trades over WebSocket. The synthetic feed is the credential-free default and is always labeled synthetic.

1. Obtain your own Finnhub API key and check your account's stock-exchange permissions, symbol/subscription limits and real-time versus delayed entitlements.
2. Put the key in the ignored `.env` file:

```dotenv
FEED_MODE=finnhub
FINNHUB_API_KEY=your-own-key
SYMBOLS=AAPL,MSFT,NVDA
```

3. Restart only the collector with updated configuration:

```powershell
docker compose up -d --force-recreate collector
```

4. In Grafana choose mode `live`. Confirm events actually arrive, record their timestamps, and document the entitlement used in your presentation.

The adapter subscribes with `{"type":"subscribe","symbol":"AAPL"}` and normalizes `trade` messages (`s`, `p`, `t`, `v`). Non-trade heartbeat messages are ignored. Provider subscription errors are quarantined, and reconnect uses bounded exponential backoff. No token is logged or stored in source control.

This adapter assumes configured US equity symbols use USD. It intentionally does not accept arbitrary forex/crypto subscriptions under that assumption. Finnhub trade messages provide no bid/ask quote data here; spread alerts are demonstrated with the synthetic quote stream. A real quote provider would need its own adapter and entitlement.

No API key was supplied during implementation. Live provider access must remain **unverified** until an authorized connection receives actual equity events. Do not describe synthetic data as live exchange prices.

Official protocol reference: https://finnhub.io/docs/api/websocket-trades
