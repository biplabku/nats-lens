#!/bin/sh
# go/no-go run 1: main eval (10 rounds/scenario, 600s healthy FP) + exporter scrape at 3s. Isolated NATS on :14222.
cd "$(dirname "$0")"
mkdir -p data/run1
python3 -I scrape.py http://127.0.0.1:17777/metrics data/run1/exporter.csv 3 &
SP=$!
date -u +%FT%TZ > data/run1/started
../target/release/nats-lens-eval --nats nats://127.0.0.1:14222 --rounds 10 --poll-interval 3 --fp-duration 600 --out-dir data/run1 > data/run1/eval.log 2>&1
echo "exit=$?" >> data/run1/eval.log
kill $SP
date -u +%FT%TZ > data/run1/finished
