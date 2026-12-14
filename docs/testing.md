# Failure demo and chaos test

Run the unit and integration tests with:

```sh
python3 -m unittest discover -s tests -v
```

The two commands below start their own local cluster, so they need no other terminals. `python3 -m eventlog demo --chaos 60` runs the failure demonstration and then the chaos test for 60 seconds on a new cluster, and exits with status 1 if a check fails. To run the chaos test alone, with the dashboard open to watch it:

```sh
python3 -m eventlog chaos --duration 60 --seed 7 --dashboard-port 8080
```

The seed repeats the same fault plan.

## Failure demonstration

`python3 -m eventlog demo` is the scripted version for a screen recording. It starts a controller and three brokers as local processes and takes about 3 minutes; `--fast` runs it in about 15 seconds, and `--pause` waits for Enter before each step. It prints the `status` table after each step:

1. Start the cluster: topic `events` with 3 partitions on all three brokers.
2. Start writing: one thread per partition, about 10 writes per second each with `acks=2`, through one idempotent `Producer`.
3. Kill the leader of events:0 with SIGKILL. The demo prints how long the controller took to elect a new leader and the new epoch, then waits until the killed broker has left every ISR. Writes to its partitions retry with the same sequence numbers in the meantime.
4. Restart it on its old data directory and print how long it took to catch up and rejoin every ISR. Leadership does not move back.
5. Partition the network between the leader of events:0 and one follower with a pair of `drop` rules. Both still reach the controller, so neither is declared dead, but each drops the other from the ISRs it leads. Writes continue with 2 ISR members.
6. Clear the rules. The follower catches up and rejoins.
7. Make every broker lose 30% of its `/produce` replies, and count the retries answered as duplicates.
8. Stop writing, wait until every partition has a full ISR and has committed its whole log, read every partition from offset 0, and print the counts of acknowledged writes, writes that gave up, records stored, records stored more than once, and acknowledged records missing.

To do it by hand with Docker Compose, run `status --watch 1` in one terminal. In another, define a shortcut that runs commands in the controller container, so they keep working while brokers are down:

```sh
el() { docker compose exec controller python -m eventlog "$@" --controller http://localhost:8000; }
el produce --topic events --partition 0 --value '"x"' --count 3
docker compose kill broker1
```

Within the 2-second heartbeat timeout b1 shows `DOWN` and b2 leads events:0 at epoch 1. By its next maintenance step, half a second later, b2 has dropped b1 from that ISR. The old records are readable and new `acks=2` writes succeed. Run `docker compose kill broker2` as well: b3 leads events:0 at epoch 2 with ISR `b3`, and `el produce --topic events --partition 0 --value '"z"'` fails with `not enough replicas: acks=2, but only 1 of 3 replicas are in sync (b3)` without storing anything. With `--acks 1` the write succeeds. A partition that b3 already led and that nobody wrote to since the kills still lists the dead brokers in its ISR. Its first `acks=2` write passes the up-front check, is appended and committed on b3 alone, and is readable, even though the command prints an error.

Now `docker compose kill broker3`, then start only the broker that is furthest behind: `docker compose start broker1`. b1 is no longer in the ISR of events:0 or events:1, so both show leader `NONE`, and `produce` and `consume` on them fail with `no in-sync replica is alive`. Before week 9 the controller promoted b1 at this point and the records it lacked were lost. Start the others with `docker compose start broker3 broker2`. b3 leads events:0 and events:1 again, pushes the missed records to b1 and b2, and adds them back to the ISRs. `consume` on partition 0 then returns every record written above.

## Chaos test

`python3 -m eventlog chaos` starts a local cluster of 3 brokers and one controller, with topic `events` on 6 partitions (replication factor 3, `acks=2`). One producer thread per partition writes 5 records per second through a shared idempotent `Producer`, and a consumer group `chaos` of `--consumers` (default 3) separate processes consumes. For `--duration` seconds it then injects random faults, heals everything, waits for the cluster to settle and checks the result. The faults follow a plan made from `--seed` (random and printed if not given), so the same seed and arguments give the same plan. `--interval` (default 3) is the average time between the starts of two faults, `--dashboard-port` also serves the [dashboard](usage.md#dashboard) for the run, with a panel for the fault plan, the timeline and the checks, and `--work-dir` keeps the logs and consumer output there (otherwise a temporary directory that is removed after a run that passes).

A fault starts 0.5 to 1.5 intervals after the previous one and lasts 1 to 3 intervals, so faults overlap. Each is picked with a weight:

| Fault | Weight | What it does |
| --- | --- | --- |
| `delay` | 3 | One broker delays its requests to one peer by 0.05 to 1.5 seconds. Above 1 second the request times out |
| `drop` | 3 | One broker drops 20% to 60% of its requests to one peer |
| `lost-replies` | 2 | One broker handles `/produce` but loses 20% to 50% of the replies |
| `duplicate` | 1 | One broker sends 20% to 60% of its requests to one peer twice |
| `partition` | 2 | One broker is cut off from both others with a pair of `drop` rules per link. All still reach the controller |
| `kill-broker` | 2 | SIGKILL one broker, restarted on its old data directory when the fault ends |
| `kill-consumer` | 2 | SIGKILL one consumer process, restarted when the fault ends under a new member id |

The plan keeps these limits: never more than one broker down at a time, at least one consumer up, and no rule that names the controller, so no broker is declared dead because of a rule. The controller itself is never touched, and if it exits during a run the test fails.

While it runs, the test prints each fault when it starts and ends, and every 2 seconds a status line:

```text
[  14.0s] produced 410 acked 405 failed 0 | logged 405 committed 405 consumed 396 (delivered 398) | group gen 3 [c1-1:0,1 c2-1:2,3 c3-1:4,5] | down: b2
```

*produced*, *acked* and *failed* are the writer's own counts. *logged* and *committed* are summed over the partitions' leaders, *consumed* is the group's committed offsets, and *delivered* counts records handed to consumers, redeliveries included. The line also lists partitions whose ISR is below `acks` (their writes are being refused) and anything that is down.

A broker or consumer that exits without being killed by the plan counts as a crash: one that is already down when its planned kill starts, one whose planned kill did not end with SIGKILL's exit code, and one found down when the chaos ends. Each is logged with its exit code and restarted.

When the duration is over, the test clears every fault rule, restarts whatever is down and stops the producers. It then waits up to 90 seconds for the cluster to converge: every partition has a reachable leader and a full ISR, every replica holds and has committed the leader's whole log, no broker has fault rules, the group has all its members with every partition assigned, and the group's committed offset of each partition equals the log end. It prints how long that took.

### Idempotent consuming

Each consumer process writes every record it processes as a line `{partition, offset, value, member}` to one file per partition, shared by all consumers. A write takes an exclusive `flock` on the file, reads what other processes added, skips each record whose offset is already in the file, appends the rest, and calls `fsync`. Only then does the consumer commit its offsets. If a process is killed mid-write, the half line at the end of the file is cut off by the next writer, and the record is delivered again. A record delivered twice, after a rebalance or a crash, therefore ends up in the output once, and the lock keeps two members that both believe they own a partition during a rebalance from both storing it. Each process also logs every delivery, marked when it was a repeat, which the checks use.

### Checks and exit code

After the convergence wait the test reads every partition from its leader, stops the consumers and the brokers, and compares the brokers' data directories. It prints a report, then these checks:

1. no acknowledged record is missing from the committed log
2. no record is stored more than once, and no record is stored that no writer sent
3. all replicas of each partition hold the same committed log
4. every committed record is in the consumer output exactly once, with the right value
5. records are first processed in offset order, and a consumer never skips an offset within one generation
6. the cluster converged within 90 seconds
7. no broker exited on its own
8. no consumer process exited on its own

The command exits with status 0 if all pass and 1 if any fails (also if the controller died), and 130 if interrupted. A failed run keeps its work directory with each process's log. This is a sample of the report, from a 60-second run with seed 2024 (the full report also lists the faults injected, the partitions that refused writes or had no leader, the time to converge, and a note on refused writes, leaderless partitions and skipped redeliveries for those that happened):

```text
  acknowledged writes:                     1204
  writes that gave up (outcome unknown):   3, of which 3 were stored anyway
          3 x not enough replicas
  retries answered as duplicates:          41 (producer idempotence, no second copy stored)
  records in the committed log:            1207
  acknowledged but missing:                0
  stored more than once:                   0
  partitions whose replicas differ:        0
  records in the consumer output:          1207 (missing 0, twice 0, wrong value 0)
  deliveries to consumers:                 1231, of which 24 redeliveries skipped by the idempotent consumer
  out of order / gaps:                     0 / 0
```

In that run the cluster converged 0.3 seconds after the chaos ended. The 3 writes that gave up all ended with `not enough replicas`, and all 3 had been stored. The writer could not know that, which is the ambiguity described under [Model and guarantees](design.md#model-and-guarantees). The 24 redeliveries are records delivered again after a rebalance, and are why the consumer must be idempotent.
