# Polymarket trade feed

A small Python service that prints every Polymarket fill, resolution and payout
from Polygon as it happens, using one Bitquery WebSocket subscription.

```
07:16:47  FILL  0x4524…dc71  SELL Up         @ 0.980       227.3 sh  $   222.67  fee $0.22  3 makers  lag  0.9s  BTC_USD_TWAP_60 up or down, 5m from 2026-12-02 07:15:00
07:16:47  FILL  0x6f20…c97b  BUY  No         @ 0.490       200.0 sh  $    97.97  fee $0.50  1 maker   lag  0.9s  Will 4 Jensen Huang affairs be reported by December 31?
07:16:58  RESOLVED  Bitcoin above 61,600 on December 2, 2AM ET?  ->  No
07:16:49  PAYOUT    $     83.94  to 0x1212…2600  SOL_USD_TWAP_60 up or down, 5m from 2026-12-02 07:10:00Z
```

Walkthrough: [Polymarket API: build a live trade feed](https://bitquery.io/blog/polymarket-api-trade-feed)

## Run it

```bash
git clone https://github.com/bitquery/polymarket-trade-feed && cd polymarket-trade-feed
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
echo 'BITQUERY_TOKEN=your_access_token' > .env
python feed.py
```

Get a token at [account.bitquery.io](https://account.bitquery.io/auth/signup).

| Command | What it does |
|---|---|
| `python feed.py` | Prints fills, resolutions and payouts (3 streams) |
| `python feed.py --no-payouts` | Fills and resolutions only (2 streams, fits the free trial) |
| `python feed.py --log data/fills.csv --minutes 30` | Logs each fill's lag for 30 minutes |
| `python latency.py data/fills.csv` | Median, p90 and p99 lag from the log |
| `python poll_compare.py --minutes 5` | The same lag for a client that polls the HTTP API every second |

## What each line means

- **FILL** is one matched order, printed once. `SELL Up @ 0.980` means the
  trader who crossed the book sold "Up" shares at $0.98 each. `3 makers` is the
  number of resting orders the trade filled. `lag` is the time from the Polygon
  block's timestamp to the moment the message reached this process.
- **RESOLVED** is a market's result. `no single winner (split payout)` means the
  market paid both sides, for example 50/50 on a voided match.
- **PAYOUT** is a winner redeeming outcome shares for cash. Redemptions that pay
  $0 are dropped on the server.

## Five things the code handles

1. **Each trade arrives as several rows.** A match emits one row per resting
   order plus one row for the taker. On the taker's row the counterparty is a
   Polymarket contract: the exchange that emitted the event or the router the
   transaction was sent to. `is_taker()` keeps that row. Printing every row
   shows each trade twice.
2. **`Price` is null on the stream.** The HTTP query returns it, the WebSocket
   does not. The feed computes `CollateralAmount / Amount`, which matched
   `Price` exactly on 11,287 rows we checked over HTTP.
3. **`MarketId` is empty on one exchange.** Fills on
   `0x862f1cff1bd6246a2585e3622137e6f961b34e55` carry no market id, so the feed
   keys markets on `ConditionId`.
4. **A resolution can have no winner.** An empty winning label means the
   payout was split, `[1, 1]` in the on-chain `payoutNumerators`.
5. **A dropped socket loses fills silently.** After a reconnect, `backfill()`
   re-reads every fill since the last printed block over HTTP and skips
   duplicates.

## Cost

Bitquery bills each cube in a subscription as its own stream, plus the data
pushed over the socket. See the article for measured stream-minutes and GB.
The free trial allows 2 simultaneous streams, so use `--no-payouts` there.

## Files

- `queries.py`: the subscription and the backfill query
- `feed.py`: the feed
- `latency.py`: lag summary
- `poll_compare.py`: polling comparison

This repository reads data only. It places no orders.

MIT licence.
