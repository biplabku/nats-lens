"""Scrape prometheus-nats-exporter (-jsz=all) every INTERVAL s; append raw samples to CSV.
Usage: python3 -I scrape.py <url> <out.csv> <interval_s>
Columns: ts_unix, metric, stream, consumer, value
"""
import csv, re, sys, time, urllib.request

url, out, interval = sys.argv[1], sys.argv[2], float(sys.argv[3])
KEEP = re.compile(r"^jetstream_(consumer_\w+|stream_first_seq|stream_last_seq)\{")
LAB = re.compile(r'(\w+)="([^"]*)"')

with open(out, "a", newline="") as f:
    w = csv.writer(f)
    if f.tell() == 0:
        w.writerow(["ts_unix", "metric", "stream", "consumer", "value"])
    while True:
        t0 = time.time()
        try:
            body = urllib.request.urlopen(url, timeout=2).read().decode()
            for line in body.splitlines():
                if not KEEP.match(line):
                    continue
                name, rest = line.split("{", 1)
                labels, val = rest.rsplit("}", 1)
                lab = dict(LAB.findall(labels))
                w.writerow([f"{t0:.3f}", name, lab.get("stream_name", ""),
                            lab.get("consumer_name", ""), val.strip()])
            f.flush()
        except Exception as e:  # keep scraping; note the gap
            w.writerow([f"{t0:.3f}", "SCRAPE_ERROR", "", "", repr(e)[:80]])
        time.sleep(max(0.0, interval - (time.time() - t0)))
