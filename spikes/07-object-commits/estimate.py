"""ESTIMATE of commit latency and request cost. Nothing here was measured by us.

Inputs are published numbers: S3 PUT p50 100 ms and p99 195 ms (Turbopuffer's architecture page),
fitted to a lognormal curve, and list prices per 1,000 PUTs in us-east-1.
Load is steady: writes arrive all the time, and one head write is in flight at a time.
"""
import math, random

P50, P99 = 100.0, 195.0
SIGMA = math.log(P99 / P50) / 2.3263
STANDARD, EXPRESS = 0.005 / 1000, 0.00113 / 1000
MONTH = 30 * 86400
random.seed(7)
put = lambda: P50 * math.exp(random.gauss(0, SIGMA))

def simulate(interval, large, commits=200_000):
    lat, heads, free, opened = [], 0, 0.0, 0.0
    waiting = []  # large batches: (first arrival, close, uploaded)
    if not large:
        for _ in range(commits):
            start = max(opened + interval, free)
            free = start + put()
            lat += [free - random.uniform(opened, start) for _ in range(5)]
            opened = start
        return lat, commits / (free / 1000), 1
    for k in range(commits):
        close = (k + 1) * interval
        waiting.append((close - interval, close, close + put()))
    i = 0
    while i < len(waiting):
        start = max(free, waiting[i][2])
        j = i
        while j < len(waiting) and waiting[j][2] <= start:
            j += 1
        j = max(j, i + 1)
        free = start + put()
        heads += 1
        for a, c, _ in waiting[i:j]:
            lat += [free - random.uniform(a, c) for _ in range(5)]
        i = j
    seconds = free / 1000
    return lat, (heads + len(waiting)) / seconds, 2

print("interval | batch | p50 ms | p99 ms | PUT/s | Standard $/month | Express $/month")
for interval in (50, 100, 250, 500, 1000):
    for large in (False, True):
        lat, rate, _ = simulate(interval, large)
        lat.sort()
        q = lambda p: lat[int(p * len(lat))]
        print(f"{interval} | {'large' if large else 'inline'} | {q(.5):.0f} | {q(.99):.0f} | {rate:.1f} | "
              f"{rate * MONTH * STANDARD:.0f} | {rate * MONTH * EXPRESS:.0f}")
