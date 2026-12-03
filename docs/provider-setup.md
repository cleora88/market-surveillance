# Finnhub configuration

The live collector subscribes to stock trade updates over Finnhub WebSocket. Each installation needs its own API key and suitable exchange/symbol entitlements.

## Configuration

Create `.env` from `.env.example` and configure:

```dotenv
FEED_MODE=finnhub
FINNHUB_API_KEY=your-own-key
SYMBOLS=AAPL,MSFT,NVDA,AMZN,GOOGL
```

Keep the key local. Do not include `.env` in Git, screenshots, or shared archives. Coverage and real-time or delayed access depend on the provider account.

After changing the key or symbol list, recreate the application services so the collector, quality jobs, and monitoring use consistent configuration:

```powershell
./scripts/start.ps1 -SkipBuild
```

Open the Market dashboard. Its connection indicator is global to the socket; the last-trade age is specific to the selected stock. A connected socket can legitimately wait without trades. Verify actual event timestamps before describing the feed in a demonstration.

## Adapter behavior

The adapter sends a subscription for each configured symbol and normalizes trade fields `s` (symbol), `p` (price), `t` (epoch milliseconds), and `v` (quantity). Non-trade messages do not create trades. Subscription errors trigger a reconnect with bounded backoff; error logs omit connection URLs and tokens.

Symbols are restricted to US equity ticker syntax and the adapter assigns USD. Forex and crypto subscriptions are not supported by this contract. Bid/ask data is unavailable from this trade adapter; spread alerts are validated separately with test quotes.

The payload has no unique exchange trade ID. The deterministic fallback includes the trade fields and conditions; identical legitimate trades can therefore collide. This limitation is documented rather than treated as complete exchange coverage.

Protocol reference: [Finnhub WebSocket trades](https://finnhub.io/docs/api/websocket-trades).
