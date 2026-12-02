"""Polymarket trade feed: every fill, price and payout, straight from Polygon.

One Bitquery WebSocket subscription. The feed prints:

  FILL      one line per matched order: trader, side, outcome, price, shares,
            USDC value, fee, how many resting orders it filled, and the lag
  RESOLVED  the market and its winning outcome (or a split payout)
  PAYOUT    a winner redeeming outcome tokens for USDC

Usage:
  python feed.py                       # print the feed
  python feed.py --log data/fills.csv  # also log each fill's lag for latency.py
  python feed.py --minutes 30          # stop after 30 minutes

The token comes from BITQUERY_TOKEN or a .env file next to this script.
Runs on Python 3.9 or newer.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import sys
import time
from collections import defaultdict
from datetime import datetime

import requests
import websockets

from queries import BACKFILL_QUERY, feed_subscription

WSS_URL = "wss://streaming.bitquery.io/graphql"
HTTP_URL = "https://streaming.bitquery.io/graphql"
SILENCE_LIMIT = 10      # seconds without data or keep-alive before we reconnect
BACKFILL_PAGE = 10_000  # rows per backfill request
KEEP_BLOCKS = 2_000     # how many blocks of fill keys to remember for de-duplication


def load_token() -> str:
    token = os.environ.get("BITQUERY_TOKEN")
    env = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not token and os.path.exists(env):
        for line in open(env):
            if line.startswith("BITQUERY_TOKEN="):
                token = line.split("=", 1)[1].strip()
    if not token:
        sys.exit("Set BITQUERY_TOKEN, or put BITQUERY_TOKEN=... in .env")
    return token


def block_epoch(row) -> float:
    """Block timestamp in Unix seconds. Polygon block times are whole seconds."""
    return datetime.fromisoformat(row["Block"]["Time"].replace("Z", "+00:00")).timestamp()


def is_taker(row) -> bool:
    """True for the taker's own row of a match.

    A Polymarket match emits one OrderFilled row per resting (maker) order and
    one more for the taker order. On the taker's row the counterparty is a
    Polymarket contract: the exchange that emitted the log, or the router the
    transaction was sent to. Printing every row would show each trade twice.
    """
    o = row["Trade"]["OutcomeTrade"]
    contracts = {row["Log"]["SmartContract"].lower(), (row["Transaction"]["To"] or "").lower()}
    return o["Buyer"].lower() in contracts or o["Seller"].lower() in contracts


def short(addr: str) -> str:
    return f"{addr[:6]}…{addr[-4:]}"


class Feed:
    def __init__(self, token: str, log_path: str | None, payouts: bool = True):
        self.token = token
        self.subscription = feed_subscription(payouts)
        self.bytes = 0  # data pushed over the socket, which streams are billed for
        self.seen: dict[tuple[str, int], int] = {}  # (tx hash, log index) -> block
        self.resolved: dict[str, str] = {}          # condition id -> winning outcome
        self.last_block = 0
        self.log = None
        if log_path:
            os.makedirs(os.path.dirname(log_path) or ".", exist_ok=True)
            new = not os.path.exists(log_path)
            self.log_file = open(log_path, "a", newline="")
            self.log = csv.writer(self.log_file, lineterminator="\n")
            if new:
                self.log.writerow(["received_unix", "block_time_unix", "block_number",
                                   "tx_hash", "log_index", "usd", "lag_seconds", "source"])

    # ---- trades ---------------------------------------------------------

    def on_trades(self, rows, received: float, source: str = "stream"):
        makers = defaultdict(int)  # resting orders filled, per transaction
        for t in rows:
            if not is_taker(t):
                makers[t["Transaction"]["Hash"]] += 1
        for t in rows:
            if is_taker(t):
                self.on_fill(t, makers[t["Transaction"]["Hash"]], received, source)

    def on_fill(self, t, n_makers: int, received: float, source: str):
        key = (t["Transaction"]["Hash"], int(t["Log"]["Index"]))
        block = int(t["Block"]["Number"])
        if key in self.seen:
            return
        self.seen[key] = block
        self.last_block = max(self.last_block, block)

        o, p = t["Trade"]["OutcomeTrade"], t["Trade"]["Prediction"]
        contracts = {t["Log"]["SmartContract"].lower(), (t["Transaction"]["To"] or "").lower()}
        trader = o["Seller"] if o["Buyer"].lower() in contracts else o["Buyer"]
        # IsOutcomeBuy is the order owner's direction. On the taker row the
        # order owner is the taker, so it is the side that crossed the book.
        side = "BUY " if o["IsOutcomeBuy"] else "SELL"
        shares = float(o["Amount"])
        # Price is null on the WebSocket stream (the HTTP query fills it), so
        # compute it: USDC paid per outcome share, 0 to 1.
        price = o["Price"] if o["Price"] is not None else float(o["CollateralAmount"]) / shares
        usd = float(o["CollateralAmountInUSD"] or 0)
        fee = float((o.get("Fee") or {}).get("AmountInUSD") or 0)
        lag = received - block_epoch(t)
        flag = "  [market resolved]" if p["ConditionId"] in self.resolved else ""
        print(f"{t['Block']['Time'][11:19]}  FILL  {short(trader)}  {side} {p['Outcome']['Label'][:10]:<10} "
              f"@ {price:.3f}  {shares:>10,.1f} sh  ${usd:>9,.2f}  "
              f"fee ${fee:,.2f}  {n_makers} maker{'s' if n_makers != 1 else ' '}  "
              f"lag {lag:4.1f}s  {p['Question']['Title'][:55]}{flag}")
        if self.log:
            self.log.writerow([f"{received:.3f}", f"{block_epoch(t):.0f}", block,
                               key[0], key[1], f"{usd:.2f}", f"{lag:.3f}", source])

    def prune(self):
        floor = self.last_block - KEEP_BLOCKS
        if len(self.seen) > 200_000:
            self.seen = {k: b for k, b in self.seen.items() if b >= floor}

    # ---- resolutions and payouts ----------------------------------------

    def on_resolution(self, m):
        p = m["Management"]["Prediction"]
        winner = (p.get("Outcome") or {}).get("Label")
        # An empty label means the market resolved with no single winner:
        # the payout is split, for example 50/50 on a voided over/under.
        text = winner or "no single winner (split payout)"
        self.resolved[p["Condition"]["Id"]] = text
        print(f"{m['Block']['Time'][11:19]}  RESOLVED  {p['Question']['Title'][:70]}  ->  {text}")

    def on_payout(self, s):
        st, p = s["Settlement"], s["Settlement"]["Prediction"]
        usd = float(st["Amounts"]["CollateralAmountInUSD"] or 0)
        if usd == 0:  # redeeming losing tokens pays nothing
            return
        print(f"{s['Block']['Time'][11:19]}  PAYOUT    ${usd:>10,.2f}  to {short(st['Holder'])}  "
              f"{p['Question']['Title'][:60]}")

    # ---- gap fill after a reconnect -------------------------------------

    def backfill(self):
        """Re-read every fill from the last block we printed, over HTTP."""
        if not self.last_block:
            return
        since, before = self.last_block, len(self.seen)
        while True:
            r = requests.post(HTTP_URL, timeout=120,
                              headers={"Authorization": f"Bearer {self.token}"},
                              json={"query": BACKFILL_QUERY,
                                    "variables": {"since": str(since), "limit": BACKFILL_PAGE}})
            body = r.json()
            if body.get("errors"):  # GraphQL errors arrive with HTTP 200
                print("-- backfill error:", body["errors"][0]["message"], file=sys.stderr)
                return
            rows = body["data"]["EVM"]["PredictionTrades"]
            self.on_trades(rows, time.time(), source="backfill")
            last = int(rows[-1]["Block"]["Number"]) if rows else since
            if len(rows) < BACKFILL_PAGE or last == since:
                break
            since = last  # next page starts at the last block; de-duplication drops repeats
        print(f"-- backfill: {len(self.seen) - before} missed fills recovered", file=sys.stderr)

    # ---- the socket -----------------------------------------------------

    async def read(self, ws, queue: asyncio.Queue):
        """Stamp each message the moment it arrives, then hand it off.

        Parsing and printing happen in handle(), so a slow terminal never
        delays the receive timestamp.
        """
        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=SILENCE_LIMIT)
            received = time.time()
            self.bytes += len(raw)
            queue.put_nowait((received, raw))

    async def handle(self, queue: asyncio.Queue):
        while True:
            received, raw = await queue.get()
            msg = json.loads(raw)
            if msg["type"] == "data":
                if msg["payload"].get("errors"):
                    raise RuntimeError(msg["payload"]["errors"][0]["message"])
                evm = msg["payload"]["data"]["EVM"]
                self.on_trades(evm.get("PredictionTrades") or [], received)
                for m in evm.get("PredictionManagements") or []:
                    self.on_resolution(m)
                for s in evm.get("PredictionSettlements") or []:
                    self.on_payout(s)
                self.prune()
                if self.log:
                    self.log_file.flush()
            elif msg["type"] in ("error", "connection_error"):
                raise RuntimeError(str(msg.get("payload")))
            # "connection_ack" and "ka" (keep-alive) need no action

    async def run_once(self):
        async with websockets.connect(f"{WSS_URL}?token={self.token}",
                                      subprotocols=["graphql-ws"],
                                      max_size=None, ping_interval=None) as ws:
            await ws.send(json.dumps({"type": "connection_init"}))
            await ws.send(json.dumps({"id": "1", "type": "start",
                                      "payload": {"query": self.subscription}}))
            await asyncio.to_thread(self.backfill)  # cover the gap since the last socket
            queue: asyncio.Queue = asyncio.Queue()
            tasks = {asyncio.create_task(self.read(ws, queue)),
                     asyncio.create_task(self.handle(queue))}
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
                for task in done:
                    task.result()  # re-raise the error that ended the session
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def run(self, minutes: float | None):
        deadline = time.time() + minutes * 60 if minutes else None
        while True:
            remaining = deadline - time.time() if deadline else None
            if remaining is not None and remaining <= 0:
                return
            try:
                await asyncio.wait_for(self.run_once(), timeout=remaining)
            except asyncio.TimeoutError:
                if deadline and time.time() >= deadline:
                    return
                print(f"-- no message for {SILENCE_LIMIT} s, reconnecting", file=sys.stderr)
            except (websockets.ConnectionClosed, OSError, RuntimeError) as e:
                print(f"-- connection lost ({e}), reconnecting", file=sys.stderr)
                await asyncio.sleep(1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--log", help="CSV file for per-fill lag (read it with latency.py)")
    ap.add_argument("--minutes", type=float, help="stop after this many minutes")
    ap.add_argument("--no-payouts", action="store_true",
                    help="skip the payout cube: two streams instead of three (fits the free trial)")
    a = ap.parse_args()
    feed = Feed(load_token(), a.log, payouts=not a.no_payouts)
    try:
        asyncio.run(feed.run(a.minutes))
    except KeyboardInterrupt:
        pass
    print(f"-- {feed.bytes / 1e6:,.1f} MB received over the socket", file=sys.stderr)
