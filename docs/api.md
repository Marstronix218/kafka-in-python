# HTTP API

Every process talks plain HTTP/JSON. Clients use the controller to find a partition's leader, then send reads and writes to that broker.

## Controller

| Method | Path | Result |
| --- | --- | --- |
| GET | `/metadata` | Configured topics and broker URLs |
| GET | `/route?topic=events&partition=0` | `leader`, `leader_epoch`, `isr`, `replicas`, broker URLs and `election` (why the current leader was chosen: `rule` `first`, `clean` or `unclean`, `previous_leader`, `previous_silent_for`, `isr_before`, `alive_replicas`, `candidates`, `elected`, `leader_epoch`, `heartbeat_timeout`, `at`), after electing a leader if the current one is dead. 503 `no in-sync replica is alive` if replicas are up but none is in the ISR, 503 `no replica is alive` if none is up |
| GET | `/health` | `alive_brokers`, `heartbeat_age` (seconds since each broker's last heartbeat, `null` if none yet) and `heartbeat_timeout` |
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

## Broker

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
