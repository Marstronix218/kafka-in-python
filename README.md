# Kafka-inspired distributed event log

A Python distributed event log with three independent HTTP brokers, partitioned append-only storage, and a controller that tracks each partition's leader, leader epoch and in-sync replicas (ISR). Leaders copy every write to the in-sync followers before acknowledging it, a failed leader is replaced only by an in-sync replica, and a restarted broker is caught up by the leaders and added back to the ISR. Producers are idempotent, and each broker has a fault-injection table for dropping, delaying or duplicating its network traffic. The controller also acts as a consumer group coordinator, and a randomized chaos test checks the guarantees under faults.

This repository covers project weeks 4 to 15 (see [Progress](#progress)). [REFERENCES.md](REFERENCES.md) lists the Kafka source files and docs that each part of the code is based on.

## Demo video

https://github.com/user-attachments/assets/5d258090-d681-476e-bc66-0b25a44d2921

[Download the narrated walkthrough (4:25)](docs/demo/eventlog-demo.mp4?raw=true) · [Download subtitles](docs/demo/eventlog-demo.srt?raw=true)

The demo follows one order through the dashboard and terminal. It shows how the order key selects a partition, how a producer retry avoids a duplicate record, and how a consumer group resumes from its committed offset. It also isolates a broker to show leader failover, continued writes, and replica catch-up.

## Quick start

Requires Python 3.11 or newer, or Docker Compose. The application itself uses only the Python standard library.

```sh
docker compose up --build -d
docker compose exec broker1 python -m eventlog produce --controller http://controller:8000 --topic events --key order-1 --value '{"status":"placed"}'
docker compose exec broker1 python -m eventlog consume --controller http://controller:8000 --topic events --partition 0 --consumer-id demo --state-dir /data/consumers --limit 10
docker compose exec controller python -m eventlog status --controller http://localhost:8000 --watch 1
```

The key chooses a partition by SHA-256. The produced result prints its partition; use that number for `consume`. Add `--commit` to save the next offset after printing records. To consume as a member of a [consumer group](#consumer-groups) instead, which needs no `--partition`, `--consumer-id` or state directory:

```sh
docker compose exec broker1 python -m eventlog consume --controller http://controller:8000 --topic events --group readers --follow
docker compose exec controller python -m eventlog groups --controller http://localhost:8000
```

`--group` makes the controller split the topic's partitions between the group's members, and each printed batch is committed to the controller. `--member-id` sets the member's name (default: random). Without `--follow` the command polls once and exits, with an error if the controller can't be reached; with it, it polls until SIGINT or SIGTERM and then leaves the group. `--group` can't be combined with `--partition`, `--consumer-id`, `--commit` or `--seek`. `groups` prints each group's topic, generation, members with their partitions, and committed offsets. The consumer offset file must stay on a persistent volume if the consumer container is recreated. In the example, broker1's `/data` volume is persistent. Commands run inside a container because the compose broker URLs use Docker network names.

Run locally instead by starting four terminals:

```sh
python3 -m eventlog controller --config config/local.json --port 9000
python3 -m eventlog broker --config config/local.json --id b1 --port 9001 --data-dir .data/b1
python3 -m eventlog broker --config config/local.json --id b2 --port 9002 --data-dir .data/b2
python3 -m eventlog broker --config config/local.json --id b3 --port 9003 --data-dir .data/b3
```

Then use `python3 -m eventlog produce --topic events --value '{"hello":"world"}'` and `python3 -m eventlog consume --topic events --partition 0 --consumer-id demo --commit`, and `python3 -m eventlog status` to inspect the cluster. `produce --count 5` writes the value as five separate records. `python3 -m eventlog consume --topic events --group readers --follow` joins the group `readers`, and `python3 -m eventlog groups` shows it. Run `python3 -m unittest discover -s tests -v` for tests.

For a web view, run `python3 -m eventlog dashboard` and open http://127.0.0.1:8080. It refreshes every second and shows:

- **Pipeline**: per partition and in total, how many records were *produced* (as producers report them), *logged* (the leader's log end), *committed* (the high watermark) and *consumed* (each group's committed offset), with the lag between the stages. A lag that has not moved for 3 seconds while the next stage is behind is marked as stalled.
- **Throughput chart**: records per second or cumulative totals for the last 180 seconds, with markers for broker down and up, leader changes, ISR shrinking and growing, fault rule changes, group rebalances and the controller going down or coming back. The line breaks where the controller was unreachable.
- **Consumer groups**: members, their partitions, the generation, committed offsets and lag.
- **Broker health strip**: the controller and each broker as up, down or alive with an unreachable log.
- The `status` table (with bars for held and committed records per replica), and forms to produce, read a partition, and add, remove or clear fault rules (**Isolate** drops all of a broker's traffic).

If the controller can't be reached the page keeps the last known state, says so in a banner, and recovers by itself. With Docker Compose the dashboard runs as the `dashboard` service on port 8080. The page only talks to the dashboard process, which reaches the cluster with the same client as the CLI. It can't kill or restart brokers; do that from the terminal, or use **Isolate**. Records produced from its form count as produced. Its POST endpoints only accept `Content-Type: application/json`, so a form on another site can't send them.

`python3 -m eventlog demo` starts its own local cluster and runs the scripted failure demonstration, and `python3 -m eventlog bench` runs one benchmark. Neither needs the four terminals above. `python3 -m eventlog demo --chaos 60` runs the demonstration and then the [chaos test](#chaos-test) for 60 seconds on a new cluster, and exits with status 1 if a check fails.

To run the chaos test alone, with the dashboard open to watch it:

```sh
python3 -m eventlog chaos --duration 60 --seed 7 --dashboard-port 8080
```

It starts its own cluster, so it also needs no terminals. The seed repeats the same fault plan.

## Model and guarantees

- Topics and partition counts are set in the JSON config at startup. Replica placement rotates across configured brokers. The sample topic has three partitions and replication factor three.
- Offsets start at zero per partition. The leader serializes writes to a partition. Reads are served by the leader and show committed records only, ordered by offset. There is no ordering guarantee across partitions.
- Each broker `fsync`s its JSONL records and stores its committed high watermark atomically. A torn final record is discarded on restart.
- For each partition the controller keeps a leader, a leader epoch and an ISR. The ISR starts as all replicas. The first election sets the epoch to 0, and every leader change adds 1.
- The controller marks a broker dead after the heartbeat timeout (2 seconds by default). A live leader keeps its partitions, even when the preferred replica comes back. When the leader is dead, the controller elects the first alive ISR member in replica order and leaves the ISR as it is. If no ISR member is alive, the partition has no leader and `/route` answers 503 `no in-sync replica is alive`, even if an out-of-sync replica is running. Starting the controller with `--unclean-leader-election` lets any alive replica lead in that case and resets the ISR to that replica alone.
- `acks` is the smallest ISR, leader included, that may accept a write. It defaults to 2 and can be 1 up to the replication factor, which is how Kafka uses `min.insync.replicas` with `acks=all`. If the ISR is smaller than `acks`, the leader answers 503 `not enough replicas` and appends nothing.
- Otherwise the leader appends the record and sends it with `/replicate` to every ISR follower, whatever `acks` is. A follower that fails, times out (1 second) or is still behind after 10 batches is removed from the ISR through the controller's `/isr`. A record is committed once every remaining ISR member holds it, so the leader's commit point is the minimum log end over the ISR. The leader then saves its new committed offset and sends `/commit` to the followers.
- If the ISR shrank below `acks` during that write, the producer gets 503 `not enough replicas after append`. The record stays in the leader's log and may already be committed, so the outcome is ambiguous, as with Kafka's `NOT_ENOUGH_REPLICAS_AFTER_APPEND`. Retrying with the same producer id and sequence is safe.
- Every ISR member holds every committed record, and only ISR members can lead, so a committed record survives any failure that leaves one ISR member alive. Unclean election gives up that guarantee.
- Each broker runs a maintenance step every 0.5 seconds for the partitions it leads. It sends ISR followers anything they lack and commits what they all hold, which commits a tail of uncommitted records a new leader inherited and repeats a `/commit` a follower missed. Then it pushes records to alive replicas outside the ISR, at most 10 batches of up to 100 records each per step, and adds a replica back to the ISR once its log matches the leader's to the end. The leader pushes; Kafka followers fetch instead. A restarted broker needs no catch-up logic of its own.
- A new leader also runs the ISR part of that step (send ISR followers what they lack, then commit) before it answers its first fetch at a new epoch. Until then its committed offset can be behind the old leader's, and a consumer that had read up to the old leader's committed offset would see it go backwards after the failover.
- A follower in the ISR accepts a batch that starts at or before its own log end + 1. A follower outside the ISR only accepts a batch that starts at or before its committed offset + 1, because its uncommitted tail may come from an older epoch. Otherwise it answers 409 with its offsets and the leader resends from its committed offset + 1. The follower replaces conflicting uncommitted records, drops anything past the leader's log end, and commits only up to the end of the batch it received.
- A follower remembers the highest `leader_last_offset` it has applied at the current leader epoch and refuses a batch with a lower one (409, nothing changed). The leader sent that batch before one already applied, for example while the follower's handler waited for the partition lock, and its truncation would remove records sent after it, which the leader may have committed and acknowledged since. The follower keeps this in memory only.
- A request handler that waits more than 2 seconds for a partition lock (1 second for `/replicate` and `/commit`) answers 503 and changes nothing. A `/produce` that reaches the append more than 2.5 seconds after it arrived is also refused with 503 and not appended. The client stops waiting after 3 seconds, so a write it has given up on is not appended long afterwards.
- `/replicate` and `/commit` carry the sender's broker ID and leader epoch. The follower compares both with the controller's current route and answers 409 if either differs, so a deposed leader can't write to followers. The controller accepts `/isr` only from the current leader at the current epoch.
- `Producer` in `client.py` writes under a producer id (a random UUID unless one is given) and numbers records per partition from 0. Every attempt for one record, retries included, uses the same producer id and sequence. If `produce()` raises, the record may or may not be stored, and an attempt may still be queued at the leader. That partition then moves to a new random producer id at sequence 0 for its next record, so a sequence is never given to two records. For each partition the log keeps the last 5 sequences and offsets of every producer, rebuilt from the records on startup and after truncation, so a new leader has them too. A sequence the leader already holds returns the original offset with `"duplicate": true`; if that record is not committed yet, the leader replicates and commits it first. The leader compares the key and value with the stored record and refuses a repeated sequence whose content differs with 422, since answering "duplicate" would acknowledge a record that is not stored. A sequence after a gap, or one older than the 5 it keeps, also gets 422 with `last_sequence`. The first record of a producer the log has never seen may use any sequence.
- `ClusterClient.produce` and the `produce` command go through a `Producer`. Each run of `produce` uses a new producer id unless `--producer-id` is given.
- Consumers own durable *next-to-read* offset files; commit after processing to get at-least-once behavior. `seek` can replay old records. Seeking beyond the end yields an empty read.
- Each broker has a table of fault rules for its own traffic, changed at runtime. See [Fault injection](#fault-injection).
- The system is CP, not AP. When a partition leaves too few in-sync replicas for `acks`, or a network partition cuts replicas off, the leader refuses writes with 503 instead of accepting records that one more failure could lose. Only ISR members can lead, so a partition with no alive ISR member has no leader and its reads and writes fail, and unclean election is off unless `--unclean-leader-election` is given. Availability is given up before committed records are.
- Consumer groups are coordinated by the controller. See [Consumer groups](#consumer-groups).

### Consumer groups

- A group is bound to one topic. `/group/join` adds a member, and every change of membership starts a new generation (a counter that starts at 0 and grows by 1) and assigns the partitions again. Assignment is by range: the sorted member ids each get a consecutive block of partitions, the first members one more when the count doesn't divide evenly, and members past the partition count get none. Every join returns a new `join_id` that the member sends with its heartbeats, commits and leave. Joining again under a known member id keeps the generation and assignment but fences the older join, so if two processes use one member id, only the one that joined last can commit; the other gets 409 and joins again.
- A member must heartbeat within the session timeout (3 seconds, `--group-session-timeout` on the controller). Expiry is lazy. Every group request first drops the members whose last heartbeat is too old and rebalances their groups, and there is no timer thread. The join and heartbeat replies carry the `session_timeout`, and `GroupConsumer.poll()` heartbeats every third of it, so poll must be called more often than that. `close()` leaves the group so its partitions move at once.
- Commits are fenced. A commit is refused with 409 if it carries an old `join_id` or generation, names a partition the member does not own in the current generation, or is below the stored offset, and with 404 if the member is unknown, for example after it missed the session timeout. A stored offset is the next offset to read. A commit may repeat it but never lowers it, so a member that missed a rebalance can't overwrite the new owner's progress. On a refusal `GroupConsumer` forgets its assignment, joins again and reads from the committed offsets.
- Group state and committed offsets are in the controller's memory only. After a controller restart every group is gone and consumers start again from offset 0.
- Delivery is at-least-once. A consumer commits after it has processed records, so after a crash, a fence or a rebalance everything past the last commit is delivered again, possibly to another member. Consumers must be idempotent; the [chaos test](#chaos-test) shows one way.
- Producers and group consumers can report how many records they sent or received per partition to the controller's `/stats`, at most once a second. The dashboard uses this for the *produced* stage and the delivered counts. These numbers are monitoring only and don't affect any guarantee.

### Current limitations

- There is no equivalent of Kafka's `replica.lag.time.max.ms`. A follower is only removed from the ISR when a push to it fails, times out, or leaves it behind after 10 batches, so a slow follower that answers within the 1-second peer timeout stays in the ISR and slows every write to its partitions (50 ms per `/replicate` cut throughput from 352-365 to 45 records/s in the [evaluation](#evaluation)).
- A follower that dies while its partition is idle stays in that partition's ISR until the next write. That write passes the `acks` check, is appended, and can then fail with `not enough replicas after append`.
- Unclean leader election can lose acknowledged records. A replica whose committed records go past or differ from the new leader's log is refused on every push and never rejoins the ISR.
- Producer state never expires, and there is no producer epoch. Two live producers sharing one id get each other's sequences rejected or answered as duplicates.
- A `Producer` sends one write at a time per partition, and the leader holds the partition lock while it replicates, so writes to one partition never overlap.
- Every HTTP request opens a new TCP connection, and every `/produce`, `/fetch`, `/replicate` and `/commit` asks the controller for the current route. One produce with two in-sync followers takes 11 requests. On macOS, above roughly 300 records/s for more than about 30 seconds, closed connections in TIME_WAIT use up the local ports, calls to the controller fail with `EADDRNOTAVAIL`, heartbeats are missed and leadership moves ([results/SUMMARY.md](results/SUMMARY.md) has the details).
- Outgoing fault rules also match the broker's own `/route` and `/heartbeat` calls to the controller. A rule with `to=*` or `to=controller` can get the broker declared dead.
- The controller is a single process that is assumed not to fail. Its leaders, epochs and ISRs are in memory only; after a restart every ISR is reset to all replicas and epochs start again, so a stale replica could be elected. This project uses a custom HTTP/JSON protocol, not Kafka's wire protocol. It does not provide exactly-once delivery or transactions, dynamic partition reassignment, retention, or multi-controller consensus.
- Consumer group state and committed offsets are in the controller's memory and are lost when it restarts, like the leaders and ISRs.
- There is no static membership: a restarted consumer joins under a new member id, and its old id stays in the group until the 3-second session timeout. Every join, leave or expiry rebalances eagerly and stops the world: all members get a new generation and read again from the committed offsets, and there is no cooperative or sticky assignment. A group reads one topic.
- The *consumed* count from `/stats` is what `poll()` returned, so it includes redelivered records, and it can pass the log size. The dashboard's lag uses committed group offsets instead. Clients report about once per second, so *produced* can trail *logged*, and a client that is killed leaves its last report behind.

## HTTP API

Controller:

| Method | Path | Result |
| --- | --- | --- |
| GET | `/metadata` | Configured topics and broker URLs |
| GET | `/route?topic=events&partition=0` | `leader`, `leader_epoch`, `isr`, `replicas` and broker URLs, after electing a leader if the current one is dead. 503 `no in-sync replica is alive` if replicas are up but none is in the ISR, 503 `no replica is alive` if none is up |
| GET | `/health` | Alive broker IDs |
| POST | `/heartbeat` | Body: `broker_id` |
| POST | `/isr` | Body: `topic`, `partition`, `leader`, `leader_epoch`, `isr`. Replaces the ISR and returns it. 409 unless the sender is the current leader at that epoch and the ISR holds the leader and only replicas |
| POST | `/group/join` | Body: `group`, `topic`, `member_id`. Adds the member (new generation and assignment if it was not in the group) or refreshes it, and gives it a new `join_id` that fences any older join of that member id. Returns `group`, `topic`, `generation`, `member_id`, `join_id`, `assignment`, `members` and `session_timeout`. 400 for an unknown topic, 409 if the group consumes another topic |
| POST | `/group/heartbeat` | Body: `group`, `member_id`, `generation`, `join_id`. Refreshes the member and returns the same fields as a join, with `rebalance: true` if the generation differs from the one sent. 404 if the member is unknown, 409 if `join_id` is from an older join |
| POST | `/group/leave` | Body: `group`, `member_id`, `join_id`. Removes the member and rebalances. Returns the new `generation` and `members`. 404 if the member is unknown, 409 if `join_id` is from an older join |
| POST | `/group/commit` | Body: `group`, `member_id`, `join_id`, `generation`, `topic`, `partition`, `offset` (the next offset to read). Returns the stored offset. 409 for an old `join_id` or generation, a partition the member doesn't own, or an offset below the stored one; 404 if the member is unknown; 400 for a negative offset |
| GET | `/group/offsets?group=readers` | `topic`, `generation` and the committed `offsets` by partition. 404 if the group is unknown, 400 without `group` |
| GET | `/groups` | Every group with its `topic`, `generation`, `members` (id, partitions, seconds since heartbeat) and `offsets`, and the `session_timeout` |
| POST | `/stats` | Body: `client_id`, `kind` (`producer` or `consumer`), `topic`, `counts` (partition to cumulative records). Stores the client's latest report. 400 for a bad kind, topic, partition or count |
| GET | `/stats` | `topics` (per partition, the `produced` and `consumed` sums over all clients) and `clients` (each client's counts and seconds since its report) |

A group request that is not a 200 means the client should join again. The group endpoints and `/stats` return 400 for a malformed body, as the other controller endpoints do.

Broker:

| Method | Path | Result |
| --- | --- | --- |
| POST | `/produce` | Body: `topic`, `partition`, `key`, `value`, `acks`, and optionally `producer_id` with `sequence`. Returns `offset`, `duplicate` and the request's `topic`, `partition`, `acks`, `producer_id`, `sequence` |
| GET | `/fetch?topic=events&partition=0&offset=0&limit=100` | Committed records and `committed_offset` (leader only) |
| GET | `/status?topic=events&partition=0` | Local `last_offset` and `committed_offset` |
| GET | `/health` | Broker ID |
| GET | `/faults` | The broker's fault rules |
| POST | `/faults` | Body: `rules` (a list; empty clears) and optional `seed`. Replaces the whole table |

The payload is JSON and each record is limited to 1 MiB. `/produce` errors:

| Status | Meaning |
| --- | --- |
| 400 | Malformed request, or `acks` outside 1 to the replication factor |
| 409 | This broker is not the leader. Clients ask the controller again and retry |
| 413 | Record over 1 MiB |
| 422 | Sequence after a gap (`out of order sequence`) or older than the last 5 the leader keeps (`duplicate sequence`). The body has `last_sequence`. Retrying the same sequence can't fix it |
| 422 | `sequence reused with different content: ...`: the leader holds this producer's sequence with a different key or value. The body has `last_sequence` and the `offset` of the stored record. Nothing is appended |
| 503 | `not enough replicas` (nothing appended), `not enough replicas after append` (appended, possibly committed), no leader, or the controller can't be reached. Clients retry |
| 503 | `partition {t}:{p} is busy on broker {id}: waited 2s for its lock`, or `request to {t}:{p} arrived {x}s ago, over the 2.5s limit, so broker {id} did not append it`. Nothing changed. Clients retry |

`/replicate` and `/commit` are internal. Both carry the sending leader's ID and `leader_epoch` and are rejected with 409 unless that pair matches the controller's route. `/replicate` sends a batch of consecutive `records` with `leader_last_offset` and the leader's `committed_offset`, and the follower answers with its own `last_offset` and `committed_offset`. A batch that starts past the point where the follower's log is known to match gets 409 with those two offsets in the body. A batch whose `leader_last_offset` is lower than one the follower already applied at the same leader epoch gets 409 `stale batch: leader_last_offset {L} at leader epoch {E} is below {stored}, which this replica already applied`, and nothing changes. Both calls answer 503 `partition {t}:{p} is busy on broker {id}: waited 1s for its lock`, with nothing changed, if the partition lock is not free within 1 second. A `/replicate` body may be up to 4 MiB plus 4 KiB. `/commit` sends an `offset` and gets the follower's `committed_offset` back. These calls are intended for the local trusted cluster.

## Inspecting the cluster

`status` puts the controller's view next to every broker's own log. This is a local three-broker cluster after 5 records were written to partition 0 and one each to partitions 1 and 2, b1 was killed, 2 more records went to partition 0, and b3 was given a delay rule:

```text
brokers   b1 DOWN   b2 up   b3 up

partition   leader  epoch  b1        b2        b3        isr
events:0    b2      1      down      *7/7      7/7       b2,b3
events:1    b2      0      down      *1/1      1/1       b2,b3,b1
events:2    b3      0      down      1/1       *1/1      b3,b1,b2

cells: records held / committed on that broker; * = leader
isr: replicas the controller counts as in sync with the leader

fault rules:
  b3      delay in path=/replicate seconds=0.2
```

Each cell is *records held / records committed* on that broker, and `*` marks the leader. The broker columns are at least 10 characters wide and all grow together when a longer cell such as `*10020/10020` needs it, so every cell has at least two spaces after it. `epoch` is the partition's leader epoch: events:0 is at 1 because b2 replaced b1, and the other two partitions never changed leader. `isr` is the controller's ISR, in replica order. b2 dropped b1 from the ISR of events:0 when it took over. events:1 and events:2 still list b1 because nothing was written to them after the kill (the second limitation above). A follower outside the ISR that holds fewer records is still catching up. A leader holding more records than it has committed is in the middle of a write, or has just taken over records from the previous leader that its next maintenance step will commit. `fault rules` lists each broker's active rules and is left out when there are none. `--watch 1` redraws the table every second, which is handy in a second terminal while stopping brokers.

## Fault injection

Every request a broker sends to a peer or to the controller, and every request it receives except `/faults`, is checked against its rule table. The first rule that matches and passes its probability roll is applied. A rule has these fields:

| Field | Values | Default |
| --- | --- | --- |
| `action` | `drop` (the request never arrives), `drop_response` (it is handled, the reply is lost), `delay`, `duplicate` (handled twice) | required |
| `direction` | `out` for calls this broker makes, `in` for requests it receives | `out` |
| `to` | a broker ID, `controller` or `*`; outgoing rules only | `*` |
| `path` | an endpoint such as `/replicate`, or `*` | `*` |
| `probability` | 0 to 1 | 1 |
| `seconds` | delay length, more than 0 and at most 60; `delay` only | |

An outgoing `drop` or `drop_response` fails with 503, worded like a network error. An outgoing delay at least as long as the caller's timeout waits out the timeout and fails. A dropped incoming request, or a dropped reply, closes the connection without an answer.

The `faults` command looks up the broker's URL from the controller and calls its `/faults`. Each `--rule` is an action followed by `KEY=VALUE` fields, and the rules given replace the broker's whole table:

```sh
python3 -m eventlog faults --broker b1                                   # show b1's rules
python3 -m eventlog faults --broker b1 --rule drop to=b2                 # b1 can't send to b2

# a network partition between b1 and b2 needs a rule on each side
python3 -m eventlog faults --broker b1 --rule drop to=b2
python3 -m eventlog faults --broker b2 --rule drop to=b1

# every broker handles /produce but loses 30% of the replies
python3 -m eventlog faults --broker all --rule drop_response direction=in path=/produce probability=0.3 --seed 1

# two rules at once: b3 sends nothing to b1 and is slow to handle replication
python3 -m eventlog faults --broker b3 --rule drop to=b1 --rule delay direction=in path=/replicate seconds=0.05

python3 -m eventlog faults --broker all --clear
```

Probability rolls come from a random generator per broker. `--seed` restarts it, so the same rules drop the same requests on every run; `--seed` alone keeps the current rules. With `drop_response` on `/produce`, the producer retries, and the leader answers the retry with the stored offset and `"duplicate": true` instead of writing a second copy.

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

`python3 -m eventlog chaos` starts a local cluster of 3 brokers and one controller, with topic `events` on 6 partitions (replication factor 3, `acks=2`). One producer thread per partition writes 5 records per second through a shared idempotent `Producer`, and a consumer group `chaos` of `--consumers` (default 3) separate processes consumes. For `--duration` seconds it then injects random faults, heals everything, waits for the cluster to settle and checks the result. The faults follow a plan made from `--seed` (random and printed if not given), so the same seed and arguments give the same plan. `--interval` (default 3) is the average time between the starts of two faults, `--dashboard-port` also serves the [dashboard](#quick-start) for the run, and `--work-dir` keeps the logs and consumer output there (otherwise a temporary directory that is removed after a run that passes).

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

In that run the cluster converged 0.3 seconds after the chaos ended. The 3 writes that gave up all ended with `not enough replicas`, and all 3 had been stored. The writer could not know that, which is the ambiguity described under [Model and guarantees](#model-and-guarantees). The 24 redeliveries are records delivered again after a rebalance, and are why the consumer must be idempotent.

## Evaluation

`python3 -m eventlog bench` starts a fresh local cluster in subprocesses, writes `--events` records from `--threads` producer threads (each with its own idempotent `Producer`) and samples every broker's `/status` every 0.25 seconds for replication lag. Every value starts with a tag, `<worker>/<index>;`, that identifies the record. When the producers stop, the benchmark waits until every replica has committed the leader's whole log and reads every partition back. A duplicate is an extra copy of a tag, and an acknowledged record counts as lost if its acknowledged offset on the leader is missing or holds a different value. It then stops the brokers and compares every replica's committed records, read from its data directory, with the leader's; the `replica diff` column counts the partitions where they differ. `--fault` is `kill-leader` (SIGKILL the leader of events:0 a third of the way in, restart it two thirds in), `lost-replies` (every broker drops the reply to 5% of `/produce` requests) or `slow-follower` (the last broker waits 50 ms before handling each `/replicate`). Each run is saved as JSON under `results/` and printed as a Markdown table. `python3 -m eventlog bench --report results/*.json` prints one table from saved runs, and `sh scripts/sweep.sh` repeats the whole sweep (36 minutes for the runs in `results/`).

The runs in [results/](results/) were made on 10 November 2026 on an Apple M2 (8 cores, 16 GB RAM, macOS 27.0.1, Python 3.11.3), with 6 producer threads, 100-character values and replication factor 3, on the code with the two fixes described under [Progress](#progress). An earlier sweep on the code before those fixes is not used here. [results/SUMMARY.md](results/SUMMARY.md) has the full tables, column definitions and the per-run numbers.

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

The failed writes in the fault-free runs come from the connection problem in the limitations, and the four runs that had them also have the four largest maximum latencies of those runs (3.8 to 14.4 seconds). 22 of the 24 failed writes ended with `EADDRNOTAVAIL` (errno 49) on a call to the controller. The other 2 are in the large run, which saved only its 5 most common error messages. Every run that went above 290 records/s for more than 30 seconds had failed writes, and no run that finished within 30 seconds had one.

## Progress

- Week 4: three independent HTTP brokers, a controller that stores partition-to-leader assignments, producer/consumer clients, and key-based partitioning with per-partition ordering.
- Week 5: broker heartbeats; the controller marks a broker failed after a timeout and stops routing clients to it.
- Weeks 6-7: durable fsynced append-only logs with torn-record recovery, and consumer offsets with commit, restart, and `seek` replay.
- Week 8: synchronous leader-to-follower replication, configurable `acks`, and a committed high watermark.
- Weeks 9-10: ISR tracking through the controller's `/isr`, leader epochs, election only from alive ISR members (unclean election as an option), commit once every ISR member holds a record, epoch fencing of `/replicate` and `/commit`, and leader-driven catch-up that adds restarted or lagging brokers back to the ISR.
- Weeks 11-12: idempotent producers with producer IDs and per-partition sequence numbers, and per-broker fault injection (drop, lost reply, delay, duplicate, and network partitions as pairs of drop rules) through `/faults` and the `faults` command.
- Weeks 13-14: the `bench` command and `scripts/sweep.sh`, with 22 runs from 10,000 to 200,000 records measuring latency, throughput, replication lag, duplicates, lost records and differences between replicas across 1, 3 and 6 partitions, `acks` 1 to 3, and three injected faults. Results are in [results/](results/).
- Week 15: the `demo` command, a narrated run that stops, restarts and partitions brokers and loses produce replies while producers keep writing, then checks every record.

- After week 15: consumer groups in the controller (join, heartbeat, leave, generation-fenced offset commits, range assignment, session timeout) with `GroupConsumer`, the `consume --group` and `groups` commands, producer and consumer stats, a dashboard with the produced, logged, committed and consumed pipeline, throughput chart and group and broker health views, and the `chaos` command (also `demo --chaos`), a randomized fault test that checks acknowledged writes, replica agreement and idempotent consumption. Tests are in `tests/test_groups.py`, `tests/test_chaos.py` and `tests/test_dashboard.py`. The HTTP servers' listen queue (`request_queue_size` in `common.py`) was raised from 5 to 128, because clients connecting at once overflowed it and macOS reset the extra connections.

A code review during weeks 13-15 found two ways to lose an acknowledged record: a late `/replicate` batch could truncate records on an in-sync follower, and a producer sequence reused after a failed write could get a record acknowledged that was never stored. Both are fixed and have regression tests, and the evaluation was rerun on the fixed code.

The optional parts of the proposal were not built: the controller is still one in-memory process (no etcd), and there is no demo with ML inference workers as consumers.
