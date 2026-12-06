# go/no-go results

## run1 — 2026-11-28 03:52–04:09 UTC (NATS 2.10 docker, exporter 0.20.3 -jsz=all, scrape 3 s, lens poll 3 s, 10 rounds)
Raw: data/run1/ (exporter.csv 17,889 rows, 0 scrape errors; eval CSVs; eval.log exit=0)

| scenario | n | nats-lens | exporter rules | lens p50 s | exporter p50 s |
|---|---|---|---|---|---|
| ACK_WAIT_VIOLATION | 10 | 10 | 8 | 8.0 | 7.9 |
| SEQUENCE_GAP | 10 | 10 | 9 | 2.0 | 1.9 |
| MAX_PENDING_THROTTLE (stall proxy) | 10 | 10 | 9 | 2.0 | 1.8 |
| NAK_STORM | 10 | 10 | 10 | 6.0 | 2.8 |
| MISSING_PROGRESS (needs config) | 10 | 10 | 0 | 2.0 | — |

Healthy 600 s: exporter rules 0 firings on 6 healthy consumers (200 scrapes each); nats-lens 0 per-consumer FP events.
Exporter misses = last-round artifacts (consumer deleted before a 2nd scrape), not blindness.

## Decision (rule fixed in PLAN.md before results): NO-GO
a) new class beyond MISSING_PROGRESS: no.  c) latency: no (equal; exporter faster on NAK_STORM).
Max possible wins = 1 of 3 (b, adversarial FPs) < 2, so run2 skipped as unable to change the outcome.
Only real edge: config-aware checks (MISSING_PROGRESS, exact throttle) — a config lint, not a paper.
Next: arXiv v2 correcting "exporter cannot see per-consumer state" claim (user approval before posting).
