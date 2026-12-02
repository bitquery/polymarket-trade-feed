"""Compare: how late does a polling client see a Polymarket fill?

Asks the HTTP API once a second for the newest Polymarket fill and records
when each new block first appears. Run it next to feed.py --log to compare
the two lags.

Usage: python poll_compare.py --minutes 5 --log data/poll.csv
Each request costs API points; one per second for 5 minutes is 300 requests.
"""

import argparse
import csv
import time
from datetime import datetime

import requests

from feed import HTTP_URL, load_token

QUERY = """
{ EVM(network: matic) {
    PredictionTrades(limit: {count: 1}, orderBy: {descending: Block_Number},
      where: {Trade: {Prediction: {Marketplace: {ProtocolName: {is: "polymarket"}}}}}) {
      Block { Number Time }
    } } }
"""

ap = argparse.ArgumentParser()
ap.add_argument("--minutes", type=float, default=5)
ap.add_argument("--interval", type=float, default=1.0)
ap.add_argument("--log", default="data/poll.csv")
a = ap.parse_args()

token, seen, end = load_token(), 0, time.time() + a.minutes * 60
out = csv.writer(open(a.log, "w", newline=""), lineterminator="\n")
out.writerow(["seen_unix", "block_number", "block_time_unix", "lag_seconds", "request_seconds"])
s = requests.Session()
s.headers["Authorization"] = f"Bearer {token}"
while time.time() < end:
    t0 = time.time()
    body = s.post(HTTP_URL, json={"query": QUERY}, timeout=30).json()
    t1 = time.time()
    rows = (body.get("data") or {}).get("EVM", {}).get("PredictionTrades") or []
    if rows:
        b = int(rows[0]["Block"]["Number"])
        bt = datetime.fromisoformat(rows[0]["Block"]["Time"].replace("Z", "+00:00")).timestamp()
        if b > seen:
            seen = b
            out.writerow([f"{t1:.3f}", b, f"{bt:.0f}", f"{t1 - bt:.3f}", f"{t1 - t0:.3f}"])
    time.sleep(max(0, a.interval - (time.time() - t0)))
