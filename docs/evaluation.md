# Evaluation

`python3 -m eventlog bench` starts a fresh local cluster in subprocesses, writes `--events` records from `--threads` producer threads (each with its own idempotent `Producer`) and samples every broker's `/status` every 0.25 seconds for replication lag. Every value starts with a tag, `<worker>/<index>;`, that identifies the record. When the producers stop, the benchmark waits until every replica has committed the leader's whole log and reads every partition back. A duplicate is an extra copy of a tag, and an acknowledged record counts as lost if its acknowledged offset on the leader is missing or holds a different value. It then stops the brokers and compares every replica's committed records, read from its data directory, with the leader's; the `replica diff` column counts the partitions where they differ. `--fault` is `kill-leader` (SIGKILL the leader of events:0 a third of the way in, restart it two thirds in), `lost-replies` (every broker drops the reply to 5% of `/produce` requests) or `slow-follower` (the last broker waits 50 ms before handling each `/replicate`). Each run is saved as JSON under `results/` and printed as a Markdown table. `python3 -m eventlog bench --report results/*.json` prints one table from saved runs, and `sh scripts/sweep.sh` repeats the whole sweep (36 minutes for the runs in `results/`).

The runs in [results/](../results/) were made on 10 November 2026 on an Apple M2 (8 cores, 16 GB RAM, macOS 27.0.1, Python 3.11.3), with 6 producer threads, 100-character values and replication factor 3, on the code with the two fixes described under [progress.md](progress.md). An earlier sweep on the code before those fixes is not used here. [results/SUMMARY.md](../results/SUMMARY.md) has the full tables, column definitions and the per-run numbers.

10,000 records per run, no faults, two runs per setting (records/s is the median, with both runs in parentheses):

| partitions | acks | records/s | p50 ms | p95 ms | p99 ms | max ms | failed |
|---|---|---|---|---|---|---|---|
| 1 | 1 | 254 (245, 264) | 22.6 | 32.1 | 47.8 | 256 | 0 |
| 1 | 2 | 249 (250, 249) | 22.5 | 34.7 | 55.1 | 266 | 0 |
| 1 | 3 | 238 (217, 259) | 22.8 | 38.5 | 82.7 | 525 | 0 |
| 3 | 1 | 303 (310, 296) | 10.8 | 22.2 | 61.2 | 7024 | 9 |
| 3 | 2 | 358 (352, 365) | 12.1 | 31.0 | 81.0 | 1537 | 0 |
| 3 | 3 | 323 (308, 338) | 11.8 | 28.8 | 70.5 | 3788 | 6 |
| 6 | 1 | 562 (548, 576) | 9.4 | 16.4 | 30.8 | 271 | 0 |
| 6 | 2 | 569 (552, 587) | 9.5 | 15.5 | 31.3 | 381 | 0 |
| 6 | 3 | 498 (578, 418) | 9.9 | 20.0 | 49.1 | 783 | 0 |

10,000 records, 3 partitions, `acks=2`, one run per fault:

| fault | records/s | p50 ms | p95 ms | p99 ms | max ms | acked | duplicates | lost | replica diff |
|---|---|---|---|---|---|---|---|---|---|
| kill-leader | 356 | 13.5 | 29.1 | 58.5 | 2034 | 10000 | 0 | 0 | 0 |
| lost-replies (5%) | 268 | 6.9 | 206.8 | 220.1 | 726 | 10000 | 0 | 0 | 0 |
| slow-follower (50 ms) | 45 | 124.6 | 143.9 | 183.5 | 2353 | 10000 | 0 | 0 | 0 |

A large run of 200,000 records on 6 partitions with `acks=2` took 673 seconds: 302 records/s, p50 14.1 ms, p99 80.6 ms, 199,991 acknowledged, 9 failed (6 of them stored anyway), 18 leader changes, 0 duplicates, 0 lost, 0 replica diff.

No run lost an acknowledged record, stored a record twice, or ended with a replica whose committed records differ from its leader's: 409,976 acknowledged records over 22 runs. In the kill-leader run the controller named a new leader for events:0 1.58 seconds after the kill, and the restarted broker was back in every ISR 1.39 seconds after its restart. In the lost-replies run the p95 and p99 are the producer's 0.2-second retry backoff; 508 retries were answered with `"duplicate": true` and the stored offset, and the log holds one copy of each record.

`acks` has no consistent effect on throughput or latency, because the leader replicates every write to every ISR member whatever `acks` is. At 1 and 6 partitions the differences between `acks` values are smaller than the gap between the two runs of one setting (418 and 578 records/s for 6 partitions, `acks=3`). At 3 partitions `acks=2` was fastest (358 records/s against 303 and 323), but 3 of the 4 runs at `acks` 1 and 3 had failed writes and an ISR down to 1, and neither `acks=2` run did. More partitions raise throughput, but not in proportion (217-264 records/s with 1 partition, 296-365 with 3, 418-587 with 6): one partition takes one write at a time, so 6 threads on 1 partition queue behind each other, and with 6 partitions each thread has a partition to itself, but all six share three Python broker processes and one controller. In-sync followers were never more than 1 record behind the leader in any sample. The slow follower stayed in the ISR because it answered within the 1-second timeout, and throughput fell from 352-365 to 45 records/s.

The failed writes in the fault-free runs come from the connection problem in the [limitations](design.md#current-limitations), and the four runs that had them also have the four largest maximum latencies of those runs (3.8 to 14.4 seconds). 22 of the 24 failed writes ended with `EADDRNOTAVAIL` (errno 49) on a call to the controller. The other 2 are in the large run, which saved only its 5 most common error messages. Every run that went above 290 records/s for more than 30 seconds had failed writes, and no run that finished within 30 seconds had one.
