# Using the cluster

How to run the cluster, read and write records, watch it, and inject faults. For a first run, the [README](../README.md#quick-start) is enough.

## Producing and consuming

Requires Python 3.11 or newer, or Docker Compose. The application itself uses only the Python standard library.

```sh
docker compose up --build -d
docker compose exec broker1 python -m eventlog produce --controller http://controller:8000 --topic events --key order-1 --value '{"status":"placed"}'
docker compose exec broker1 python -m eventlog consume --controller http://controller:8000 --topic events --partition 0 --consumer-id demo --state-dir /data/consumers --limit 10
docker compose exec controller python -m eventlog status --controller http://localhost:8000 --watch 1
```

The key chooses a partition by SHA-256. The produced result prints its partition; use that number for `consume`. Add `--commit` to save the next offset after printing records. To consume as a member of a [consumer group](design.md#consumer-groups) instead, which needs no `--partition`, `--consumer-id` or state directory:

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

## Dashboard

For a web view, run `python3 -m eventlog dashboard` and open http://127.0.0.1:8080. It refreshes every second and shows:

- **Pipeline**: per partition and in total, how many records were *produced* (as producers report them), *logged* (the leader's log end), *committed* (the high watermark) and *consumed* (each group's committed offset), with the lag between the stages. A lag that has not moved for 3 seconds while the next stage is behind is marked as stalled.
- **Throughput chart**: records per second or cumulative totals for the last 180 seconds, with markers for broker down and up, leader changes (with the reason for each election), ISR shrinking and growing, fault rule changes, group rebalances and the controller going down or coming back. The line breaks where the controller was unreachable.
- **Consumer groups**: members, their partitions, the generation, committed offsets and lag.
- **Broker health strip**: the controller and each broker as up, down or alive with an unreachable log. Each broker card has a heartbeat bar: the seconds since its last heartbeat against the controller's 2-second timeout, orange past half and red once the broker is declared dead.
- **Chaos test** (only when started by `chaos --dashboard-port`): the run's phase, the planned faults as bars on the run's time axis with a line for now, each fault's start and end and other notes as they happen, and the PASS or FAIL of each check at the end. The chaos test writes this to `chaos.json` in its work directory and the dashboard reads it from there, so it stays current while the controller is down. The dashboard stops a few seconds after the result is in; the page keeps showing it.
- The `status` table (with bars for held and committed records per replica; hover a leader to see why it was elected), and forms to produce and to read a partition.
- **Fault injection**: ready-made scenarios (network split between two brokers, a broker cut off from the controller, an isolated broker, a slow follower, lost produce replies, flaky replication). Each one says what it does and what to watch for, and adds ordinary rules to the brokers' tables, which can then be removed one by one or with **Clear all faults**. Most effects only show once records are written, because a leader contacts a caught-up follower only when it has new records. **Custom rule** builds any rule from the [table below](#fault-injection), shows only the fields that apply, lists the paths the chosen direction can match, and shows the rule in words; hovering a rule in the list does the same.

If the controller can't be reached the page keeps the last known state, says so in a banner, and recovers by itself. With Docker Compose the dashboard runs as the `dashboard` service on port 8080. The page only talks to the dashboard process, which reaches the cluster with the same client as the CLI. It can't kill or restart brokers; do that from the terminal, or use **Isolate**. Records produced from its form count as produced. Its POST endpoints only accept `Content-Type: application/json`, so a form on another site can't send them.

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

Each cell is *records held / records committed* on that broker, and `*` marks the leader. The broker columns are at least 10 characters wide and all grow together when a longer cell such as `*10020/10020` needs it, so every cell has at least two spaces after it. `epoch` is the partition's leader epoch: events:0 is at 1 because b2 replaced b1, and the other two partitions never changed leader. `isr` is the controller's ISR, in replica order. b2 dropped b1 from the ISR of events:0 when it took over. events:1 and events:2 still list b1 because nothing was written to them after the kill (the second item under [Current limitations](design.md#current-limitations)). A follower outside the ISR that holds fewer records is still catching up. A leader holding more records than it has committed is in the middle of a write, or has just taken over records from the previous leader that its next maintenance step will commit. `fault rules` lists each broker's active rules and is left out when there are none. `--watch 1` redraws the table every second, which is handy in a second terminal while stopping brokers.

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
