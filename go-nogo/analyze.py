"""Score best-practice exporter alert rules against the same runs nats-lens was scored on.
Usage: python3 -I analyze.py <run_dir>
Reads <run_dir>/exporter.csv (scrape.py) and <run_dir>/detection_results.csv (nats-lens eval).
Rules use ONLY exporter metrics, evaluated per (stream, consumer) on consecutive scrapes, like PromQL
`delta(...)`/`for:` would. No consumer config is exported (ack_wait, max_ack_pending), so
MISSING_PROGRESS has no rule and MAX_PENDING_THROTTLE uses a stall proxy.
"""
import csv, sys
from collections import defaultdict
from datetime import datetime

run = sys.argv[1]
NAK_MIN = 2

series = defaultdict(lambda: defaultdict(dict))  # (stream,consumer) -> ts -> metric -> value
first_seq = defaultdict(dict)                     # stream -> ts -> first_seq
for r in csv.DictReader(open(f"{run}/exporter.csv")):
    if r["metric"] == "SCRAPE_ERROR":
        continue
    ts, v = float(r["ts_unix"]), float(r["value"])
    m = r["metric"].replace("jetstream_", "")
    if m == "stream_first_seq":
        first_seq[r["stream"]][ts] = v
    elif r["consumer"]:
        series[(r["stream"], r["consumer"])][ts][m] = v

def fires(key):
    """Yield (ts, rule) for every scrape where a rule fires on this consumer."""
    pts = sorted(series[key].items())
    for i in range(1, len(pts)):
        (t0, a), (t1, b) = pts[i - 1], pts[i]
        g = lambda d, k: d.get(f"consumer_{k}", 0.0)
        red0, red1 = g(a, "num_redelivered"), g(b, "num_redelivered")
        if red1 > red0:
            yield t1, "ACK_WAIT_VIOLATION"
        if red0 >= NAK_MIN and red1 == red0 and g(a, "num_ack_pending") > 0 and g(b, "num_ack_pending") > 0:
            yield t1, "NAK_STORM"
        fs = first_seq[key[0]].get(t1)
        floor = g(b, "ack_floor_stream_seq")
        if fs is not None and floor > 0 and fs > floor + 1:
            yield t1, "SEQUENCE_GAP"
        if (g(b, "num_pending") > 0 and g(b, "num_ack_pending") > 0 and g(a, "num_ack_pending") > 0
                and g(b, "delivered_consumer_seq") == g(a, "delivered_consumer_seq")):
            yield t1, "MAX_PENDING_THROTTLE"

events = {k: list(fires(k)) for k in series}
STREAM = {"ACK_WAIT_VIOLATION": "EVAL_ACK", "SEQUENCE_GAP": "EVAL_GAP", "MAX_PENDING_THROTTLE": "EVAL_THROT",
          "NAK_STORM": "EVAL_NAK", "MISSING_PROGRESS": "EVAL_PROG"}
ts_of = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()

rows = list(csv.DictReader(open(f"{run}/detection_results.csv")))
out = defaultdict(lambda: {"n": 0, "lens": 0, "exp": 0, "lens_lat": [], "exp_lat": []})
for i, r in enumerate(rows):
    sc, t = r["scenario"], ts_of(r["injected_at"])
    nxt = [ts_of(x["injected_at"]) for x in rows[i + 1:] if x["scenario"] == sc][:1]
    end = min(nxt[0] if nxt else t + 60, t + 60)
    hit = sorted(ft for (st, _), ev in events.items() if st == STREAM[sc]
                 for ft, rule in ev if rule == sc and t <= ft < end)
    o = out[sc]
    o["n"] += 1
    if r["detected"] == "true":
        o["lens"] += 1
        o["lens_lat"].append(float(r["detection_latency_ms"]) / 1000)
    if hit:
        o["exp"] += 1
        o["exp_lat"].append(hit[0] - t)

med = lambda xs: sorted(xs)[len(xs) // 2] if xs else float("nan")
print(f"{'scenario':22} {'n':>3} {'lens':>5} {'exporter':>8} {'lens_p50_s':>10} {'exp_p50_s':>9}")
for sc, o in out.items():
    print(f"{sc:22} {o['n']:>3} {o['lens']:>5} {o['exp']:>8} {med(o['lens_lat']):>10.1f} {med(o['exp_lat']):>9.1f}")

# False positives: exporter rules firing on the healthy FP-scenario consumers.
fp = defaultdict(int)
scrapes = defaultdict(int)
for (st, c), ev in events.items():
    if st.startswith("EVAL_FP_") or st == "EVAL_HEALTHY":
        scrapes[(st, c)] = len(series[(st, c)])
        for _, rule in ev:
            fp[(st, c, rule)] += 1
print("\nexporter-rule FPs on healthy consumers (consumer, rule, firings / scrapes):")
for (st, c), n in sorted(scrapes.items()):
    hits = {rule: k for (s2, c2, rule), k in fp.items() if (s2, c2) == (st, c)}
    print(f"  {st}/{c}: {hits or 0} / {n}")
