# Progress

What was built in each week of the project.

- Week 4: three independent HTTP brokers, a controller that stores partition-to-leader assignments, producer/consumer clients, and key-based partitioning with per-partition ordering.
- Week 5: broker heartbeats; the controller marks a broker failed after a timeout and stops routing clients to it.
- Weeks 6-7: durable fsynced append-only logs with torn-record recovery, and consumer offsets with commit, restart, and `seek` replay.
- Week 8: synchronous leader-to-follower replication, configurable `acks`, and a committed high watermark.
- Weeks 9-10: ISR tracking through the controller's `/isr`, leader epochs, election only from alive ISR members (unclean election as an option), commit once every ISR member holds a record, epoch fencing of `/replicate` and `/commit`, and leader-driven catch-up that adds restarted or lagging brokers back to the ISR.
- Weeks 11-12: idempotent producers with producer IDs and per-partition sequence numbers, and per-broker fault injection (drop, lost reply, delay, duplicate, and network partitions as pairs of drop rules) through `/faults` and the `faults` command.
- Weeks 13-14: the `bench` command and `scripts/sweep.sh`, with 22 runs from 10,000 to 200,000 records measuring latency, throughput, replication lag, duplicates, lost records and differences between replicas across 1, 3 and 6 partitions, `acks` 1 to 3, and three injected faults. Results are in [results/](../results/).
- Week 15: the `demo` command, a narrated run that stops, restarts and partitions brokers and loses produce replies while producers keep writing, then checks every record.

- After week 15: consumer groups in the controller (join, heartbeat, leave, generation-fenced offset commits, range assignment, session timeout) with `GroupConsumer`, the `consume --group` and `groups` commands, producer and consumer stats, a dashboard with the produced, logged, committed and consumed pipeline, throughput chart and group and broker health views, and the `chaos` command (also `demo --chaos`), a randomized fault test that checks acknowledged writes, replica agreement and idempotent consumption. Tests are in `tests/test_groups.py`, `tests/test_chaos.py` and `tests/test_dashboard.py`. The HTTP servers' listen queue (`request_queue_size` in `common.py`) was raised from 5 to 128, because clients connecting at once overflowed it and macOS reset the extra connections.

A code review during weeks 13-15 found two ways to lose an acknowledged record: a late `/replicate` batch could truncate records on an in-sync follower, and a producer sequence reused after a failed write could get a record acknowledged that was never stored. Both are fixed and have regression tests, and the evaluation was rerun on the fixed code.

The optional parts of the proposal were not built: the controller is still one in-memory process (no etcd), and there is no demo with ML inference workers as consumers.
