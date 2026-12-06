# nats-lens go/no-go (started 2026-11-27)

Question: does nats-lens catch something that best-practice alerts on prometheus-nats-exporter (-jsz=all) miss?
The TNSM/TDSC/arXiv-v1 claim "exporter has no per-consumer state" is FALSE (exporter v0.20.3 exposes
num_ack_pending, num_pending, num_redelivered, num_waiting, delivered/ack_floor seqs, stream first_seq).
Exporter does NOT expose consumer config (ack_wait, max_ack_pending).

## Decision rule (fixed before results)
GO (rebuild paper as empirical failure study) only if nats-lens beats exporter rules on >= 2 of:
  a) detects a class the rules can't, other than MISSING_PROGRESS (a config lint)
  b) fewer false positives on healthy + adversarial boundary cases at equal detection
  c) clearly lower detection latency (> 1 poll interval at p50)
NO-GO otherwise -> post arXiv v2 correcting the baseline claim, then stop.

## Isolation from queue-chaos (hard rules)
- Containers nlgo-nats, nlgo-exporter, network nlgo-net; ports 14222/18222/17777 only.
- Before any run: `pgrep -f chaos.py` must be empty (timing-sensitive results; no CPU contention).
- Run with `nice`. Never touch queue-chaos files, containers, or ports (6390, 5440, toxiproxy).
- Teardown: `docker rm -f nlgo-nats nlgo-exporter; docker network rm nlgo-net`.

## Loop
1. run<N>.sh -> data/run<N>/ (raw exporter.csv + eval CSVs + log; never delete, archive)
2. `python3 -I analyze.py data/run<N>` -> paste table into RESULTS.md with date
3. If a rule is unfair (too weak or too strong), fix analyze.py, note why in RESULTS.md, re-score same data
4. Adversarial boundary cases: nats-lens-eval-extended (run2) after run1 scored
5. Apply decision rule; record in RESULTS.md

## Status
- [x] run1: main eval, 10 rounds/scenario, 600 s healthy (2026-11-27)
- [-] run2: skipped (cannot change outcome)
- [x] decision 2026-11-27: NO-GO (see RESULTS.md)
