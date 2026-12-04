# Polymarket trade feed

A small Python service that prints every Polymarket fill, resolution and payout
from Polygon as it happens, using one Bitquery WebSocket subscription.

```
09:24:14  FILL  0x8b3325a8551923edee96b9294357bfbd42d96778  BUY  No         @ 0.987        77.9 sh  $    76.90  fee $0.05  2 makers  lag  0.9s  Exact Score: Jeonbuk FC 3 - 3 Gamba Osaka?
09:24:14  FILL  0x7d670bc606c9952c665b860f127e708ed71411ca  BUY  Up         @ 0.300         7.5 sh  $     2.25  fee $0.08  2 makers  lag  0.9s  BTC_USD_TWAP_60 up or down, 15m from 2026-12-02 09:15:0
09:24:14  RESOLVED  Counter-Strike: MOUZ vs FUT Esports - Map 2 Winner  ->  FUT Esports
09:24:14  RESOLVED  Map 3 Total Rounds: Over/Under 21.5  ->  no single winner (split payout)
09:24:20  PAYOUT    $     27.12  to 0xada100db00ca00073811820692005400218fce1f  Counter-Strike: MOUZ vs FUT Esports - Map 2 Winner
```

Walkthrough: [Polymarket API: build a live trade feed](https://bitquery.io/blog/polymarket-api-trade-feed)

Over one hour on 2 December 2026, from a small AWS server in Singapore, a fill
reached this feed a median of 0.86 s after its Polygon block, and 99% within 2.4 s
(51,003 fills, no reconnects).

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
| `python feed.py --log data/fills.csv --minutes 60` | Logs each fill's lag for 60 minutes |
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
