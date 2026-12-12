# Kafka-inspired distributed event log

A small version of Kafka written in Python, using only the standard library. Three brokers keep records in partitioned, append-only logs on disk, and a controller decides which broker leads each partition. A write is acknowledged only after every in-sync replica has stored it, so an acknowledged record survives a broker crash.

This was built as a course project over weeks 4 to 15 ([what was done each week](docs/progress.md)). [REFERENCES.md](REFERENCES.md) lists the Kafka source files and docs each part is based on.

## Demo video

https://github.com/user-attachments/assets/5d258090-d681-476e-bc66-0b25a44d2921

[Download the video (4:25)](docs/demo/eventlog-demo.mp4?raw=true) · [Download subtitles](docs/demo/eventlog-demo.srt?raw=true)

The video follows one order record through the dashboard and the terminal: which partition its key picks, a producer retry that doesn't create a duplicate, a consumer group resuming from its saved offset, and a broker cut off from the network while writes continue.

## What it does

- Three brokers and one controller, each a separate process, talking HTTP/JSON
- Records are spread over partitions by key and kept in order within each partition
- Each partition has a leader and followers; writes are copied to the in-sync followers before they are acknowledged
- When a leader dies, the controller picks a new one from the in-sync replicas; a restarted broker is caught up and added back automatically
- Idempotent producers: a retried write is stored once
- Consumer groups that split a topic's partitions between members
- Fault injection on each broker: dropped, delayed, duplicated or unanswered requests, and network partitions
- A web dashboard, a scripted failure demo, a randomized chaos test and a benchmark

## How it works

```text
  producer ── 1. who leads events:0? ──▶ controller ◀── heartbeats ── b1, b2, b3
     │
     ├── 2. write ──▶ b1 (leader) ── 3. copy ──▶ b2, b3 (followers)
     │
     ◀── 4. ack ───── b1, once b2 and b3 have stored the record
```

1. The producer asks the controller which broker leads the record's partition.
2. It sends the record to that leader.
3. The leader appends the record to its log and copies it to each follower in the in-sync replica set (ISR).
4. Once every ISR member has it, the record is committed and the leader answers the producer. Consumers only see committed records.

If a broker misses heartbeats for 2 seconds, the controller marks it dead, and each partition it led gets a new leader from the in-sync replicas. If fewer than `acks` replicas (2 by default) are in sync, the leader refuses the write rather than store a record that one more failure could lose. [docs/design.md](docs/design.md) has the exact rules.

## Quick start

You need Docker Compose, or Python 3.11 or newer. There are no packages to install.

The fastest way to see it work is the scripted demo, which starts its own cluster, kills, restarts and cuts off brokers while writing, then counts lost and duplicated records (about 15 seconds):

```sh
python3 -m eventlog demo --fast
```

To run a cluster and use it yourself with Docker Compose:

```sh
docker compose up --build -d

# write a record
docker compose exec broker1 python -m eventlog produce --controller http://controller:8000 \
  --topic events --key order-1 --value '{"status":"placed"}'

# read it back as a member of the consumer group "readers"
docker compose exec broker1 python -m eventlog consume --controller http://controller:8000 \
  --topic events --group readers

# see who leads each partition and how many records each broker holds
docker compose exec controller python -m eventlog status --controller http://localhost:8000
```

The dashboard is at http://localhost:8080. To run the cluster without Docker, see [docs/usage.md](docs/usage.md).

## Commands

All commands are run as `python3 -m eventlog <command>`. Add `--help` to any of them for its options.

| Command | What it does |
| --- | --- |
| `controller`, `broker` | Start the controller or one broker |
| `produce` | Write records to a topic |
| `consume` | Read records, from one partition or as part of a consumer group |
| `status` | Show brokers, partition leaders, ISRs and each replica's log size |
| `groups` | Show consumer groups, their members and committed offsets |
| `faults` | Show or change a broker's fault rules |
| `dashboard` | Serve the web dashboard on port 8080 |
| `demo` | Run the scripted failure demo on a new local cluster |
| `chaos` | Run the randomized chaos test on a new local cluster |
| `bench` | Run a benchmark and save the results to `results/` |

Run the tests with `python3 -m unittest discover -s tests -v`.

## Results

22 benchmark runs on an Apple M2 wrote 409,976 acknowledged records, including runs where the leader was killed, 5% of replies were lost, or a follower was slow. No acknowledged record was lost, none was stored twice, and every replica ended with the same log as its leader. Without faults, throughput was 238 to 569 records per second (median of two runs), depending on the number of partitions and `acks`. After the leader was killed, the controller named a new one in 1.58 seconds. Full tables are in [docs/evaluation.md](docs/evaluation.md).

## Limitations

- The controller is a single process that keeps its state in memory. If it restarts, leaders, ISRs and consumer group offsets are lost.
- It uses its own HTTP/JSON protocol, not Kafka's, and has no transactions, exactly-once delivery, retention or partition reassignment.
- Every request opens a new TCP connection. On macOS, above about 300 records per second for 30 seconds, the local ports run out and some writes fail.
- A slow follower stays in the ISR as long as it answers within 1 second, and slows down every write to its partitions.

The full list is in [docs/design.md](docs/design.md#current-limitations).

## Project layout

```text
eventlog/
  controller.py   leaders, leader epochs, ISRs, heartbeats, consumer groups
  broker.py       stores partitions and replicates writes to followers
  storage.py      the append-only log on disk for one partition
  client.py       cluster client, idempotent producer, consumers
  faults.py       per-broker fault rules
  dashboard.py    web dashboard (with dashboard.html)
  demo.py         scripted failure demo
  chaos.py        randomized chaos test
  bench.py        benchmark
  __main__.py     command line
config/           cluster configs for local runs and Docker Compose
tests/            unit and integration tests
results/          benchmark results (JSON) and SUMMARY.md
```

## More documentation

- [docs/usage.md](docs/usage.md): running without Docker, consuming options, the dashboard, reading the `status` table, fault injection
- [docs/design.md](docs/design.md): replication, leader election, idempotent producers, consumer groups, and all known limitations
- [docs/api.md](docs/api.md): HTTP endpoints of the controller and brokers
- [docs/testing.md](docs/testing.md): the failure demo step by step, and the chaos test with its checks
- [docs/evaluation.md](docs/evaluation.md): benchmark setup and results
- [docs/progress.md](docs/progress.md): what was built each week
