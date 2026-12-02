"""Summarise the lag between a Polymarket fill on Polygon and its arrival here.

lag = time the WebSocket message arrived - timestamp of the block holding the fill.

Usage: python latency.py data/fills.csv
"""

import csv
import statistics
import sys


def pct(values, q):
    """Exact percentile, nearest-rank method."""
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round(q / 100 * len(s) + 0.5)) - 1))
    return s[k]


def summarise(label, lags):
    if not lags:
        print(f"{label}: no rows")
        return
    print(f"{label}: n={len(lags):,}  median={statistics.median(lags):.2f}s  "
          f"p90={pct(lags, 90):.2f}s  p99={pct(lags, 99):.2f}s  max={max(lags):.2f}s")


rows = [r for r in csv.DictReader(open(sys.argv[1])) if r["source"] == "stream"]
summarise("per fill ", [float(r["lag_seconds"]) for r in rows])

# A block's fills arrive in one message, so busy blocks weigh more per fill.
first_seen = {}
for r in rows:
    b = r["block_number"]
    first_seen[b] = min(first_seen.get(b, 1e18), float(r["lag_seconds"]))
summarise("per block", list(first_seen.values()))
