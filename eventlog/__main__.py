"""Command line for the controller, brokers, producer and consumer."""

import argparse
import json
import signal
import sys
import threading
import time

from .bench import run_bench
from .broker import run_broker
from .chaos import chaos_test, run_chaos, run_consumer
from .client import ClusterClient, Consumer, GroupConsumer, Producer
from .common import DEFAULT_ACKS, APIError, load_config
from .controller import run_controller
from .dashboard import run_dashboard
from .demo import run_demo


DEFAULT_CONTROLLER_URL = 'http://127.0.0.1:9000'


def json_value(text):
    """Parse a command line argument as JSON."""
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not valid JSON (strings need quotes, e.g. '\"hello\"' or "
            "'{\"status\":\"placed\"}')") from None


def build_parser():
    """Build the argument parser with one subcommand per role."""
    parser = argparse.ArgumentParser(prog='python -m eventlog')
    sub = parser.add_subparsers(dest='command', required=True)

    controller = sub.add_parser('controller')
    controller.add_argument('--config', required=True)
    controller.add_argument('--host', default='127.0.0.1')
    controller.add_argument('--port', type=int, default=9000)
    controller.add_argument('--heartbeat-timeout', type=float, default=2.0)
    controller.add_argument('--unclean-leader-election', action='store_true',
                            help='if no in-sync replica is alive, let any alive replica '
                                 'lead (committed records it lacks are lost)')
    controller.add_argument('--group-session-timeout', type=float, default=3.0,
                            help='seconds without a heartbeat before a consumer group '
                                 'member is dropped and the group rebalances')

    broker = sub.add_parser('broker')
    broker.add_argument('--config', required=True)
    broker.add_argument('--id', required=True)
    broker.add_argument('--controller', default=DEFAULT_CONTROLLER_URL)
    broker.add_argument('--host', default='127.0.0.1')
    broker.add_argument('--port', type=int, required=True)
    broker.add_argument('--data-dir', required=True)

    producer = sub.add_parser('produce')
    producer.add_argument('--controller', default=DEFAULT_CONTROLLER_URL)
    producer.add_argument('--topic', required=True)
    producer.add_argument('--value', required=True, type=json_value, help='JSON value')
    producer.add_argument('--key')
    producer.add_argument('--partition', type=int)
    producer.add_argument('--acks', type=int, default=DEFAULT_ACKS)
    producer.add_argument('--retries', type=int, default=3)
    producer.add_argument('--producer-id',
                          help='producer id to write under (default: a new random id)')
    producer.add_argument('--sequence', type=int, default=0,
                          help='sequence number of the first record (default 0); resending '
                               'a stored producer id and sequence returns the stored offset')
    producer.add_argument('--count', type=int, default=1,
                          help='write the value this many times as separate records, '
                               'printing one acknowledgement per line')

    consumer = sub.add_parser(
        'consume', description='Read one partition with --partition and --consumer-id, or '
                               'join a consumer group with --group and read the partitions '
                               'it assigns.')
    consumer.add_argument('--controller', default=DEFAULT_CONTROLLER_URL)
    consumer.add_argument('--topic', required=True)
    consumer.add_argument('--partition', type=int)
    consumer.add_argument('--consumer-id')
    consumer.add_argument('--state-dir', default='.data/consumers')
    consumer.add_argument('--limit', type=int, default=100)
    consumer.add_argument('--commit', action='store_true',
                          help='commit next offset after printing records')
    consumer.add_argument('--seek', type=int)
    consumer.add_argument('--group', help='consume as a member of this consumer group, '
                                          'committing after each printed batch')
    consumer.add_argument('--member-id', help='member id in the group (default: random)')
    consumer.add_argument('--follow', action='store_true',
                          help='with --group, keep polling until SIGINT or SIGTERM, then '
                               'leave the group')
    consumer.add_argument('--poll-interval', type=float, default=0.2, metavar='SECONDS',
                          help='with --follow, wait this long after an empty poll')

    groups = sub.add_parser('groups', help='show consumer groups, their members and '
                                           'committed offsets')
    groups.add_argument('--controller', default=DEFAULT_CONTROLLER_URL)

    dashboard = sub.add_parser('dashboard', help='serve a web page for status, produce, read '
                                                 'and fault rules')
    dashboard.add_argument('--controller', default=DEFAULT_CONTROLLER_URL)
    dashboard.add_argument('--host', default='127.0.0.1')
    dashboard.add_argument('--port', type=int, default=8080)
    # Set by `chaos --dashboard-port` to show the chaos test's timeline
    dashboard.add_argument('--chaos-file', help=argparse.SUPPRESS)

    status = sub.add_parser('status', help="show brokers, leaders, and each replica's log")
    status.add_argument('--controller', default=DEFAULT_CONTROLLER_URL)
    status.add_argument('--watch', type=float, metavar='SECONDS',
                        help='redraw every SECONDS until interrupted')

    faults = sub.add_parser(
        'faults', help="show, replace, or clear a broker's fault injection rules",
        description="With no --rule or --clear, print the broker's rules. Each --rule "
                    'is an action (drop, drop_response, delay, duplicate) followed by '
                    'KEY=VALUE fields: direction=out|in, to=BROKER|controller|*, '
                    'path=/replicate|/produce|...|*, probability=0..1, seconds=N (delay). '
                    "The given rules replace the broker's whole table.")
    faults.add_argument('--controller', default=DEFAULT_CONTROLLER_URL)
    faults.add_argument('--broker', required=True, help="broker id, or 'all'")
    change = faults.add_mutually_exclusive_group()
    change.add_argument('--rule', nargs='+', action='append', metavar='FIELD',
                        help='e.g. --rule drop to=b2 path=/replicate')
    change.add_argument('--clear', action='store_true', help='remove every rule')
    faults.add_argument('--seed', type=int,
                        help="restart the broker's probability rolls from this seed")

    bench = sub.add_parser(
        'bench', help='start a local cluster, write records, and measure the result',
        description='Starts a controller and brokers as subprocesses, writes --events '
                    'records with idempotent producers, then reads every partition back '
                    'and counts duplicates and lost records. Saves a JSON file under --out '
                    'and prints a Markdown table.')
    bench.add_argument('--events', type=int, default=10_000)
    bench.add_argument('--partitions', type=int, default=3)
    bench.add_argument('--acks', type=int, default=DEFAULT_ACKS,
                       help='smallest ISR, leader included, that may accept a write')
    bench.add_argument('--threads', type=int, default=6,
                       help='producer threads, each with its own producer id')
    bench.add_argument('--value-size', type=int, default=100,
                       help="length of each record's string value")
    bench.add_argument('--fault', default='none',
                       choices=['none', 'kill-leader', 'lost-replies', 'slow-follower'],
                       help='kill-leader: SIGKILL the leader of partition 0 a third of the '
                            'way in, restart it two thirds in. lost-replies: every broker '
                            'drops the reply to --fault-probability of /produce requests. '
                            'slow-follower: the last broker waits --fault-delay before '
                            'handling each /replicate')
    bench.add_argument('--fault-probability', type=float, default=0.05)
    bench.add_argument('--fault-delay', type=float, default=0.05, metavar='SECONDS')
    bench.add_argument('--seed', type=int, default=1, help='seed for fault rule rolls')
    bench.add_argument('--brokers', type=int, default=3)
    bench.add_argument('--replication-factor', type=int, default=3)
    bench.add_argument('--retries', type=int, default=10,
                       help='retries per record before the producer gives up')
    bench.add_argument('--heartbeat-timeout', type=float, default=2.0,
                       help="controller's heartbeat timeout in seconds")
    bench.add_argument('--out', default='results', help='directory for the JSON result')
    bench.add_argument('--report', nargs='+', metavar='JSON',
                       help='print one table for these saved results instead of running')

    demo = sub.add_parser(
        'demo', help='narrated fault-injection demo on a local cluster',
        description='Starts a local cluster and a background producer, then kills and '
                    'restarts a leader, partitions the network, and loses produce replies, '
                    'showing the cluster status after each step. Ends by reading every '
                    'record back.')
    pace = demo.add_mutually_exclusive_group()
    pace.add_argument('--fast', action='store_true', help='short pauses (about 15 seconds)')
    pace.add_argument('--pause', action='store_true', help='wait for Enter before each step')
    demo.add_argument('--chaos', type=float, metavar='SECONDS',
                      help='afterwards, run the chaos test for this many seconds on a new '
                           'cluster')

    chaos = sub.add_parser(
        'chaos', help='random faults and crashes on a local cluster, then check the result',
        description='Starts a local cluster, producer threads and a consumer group of '
                    'separate processes, then for --duration seconds randomly delays, drops '
                    'and duplicates broker traffic, loses produce replies, partitions the '
                    'network and kills brokers and consumers. Afterwards it heals everything, '
                    'waits for the cluster to converge and checks that no acknowledged record '
                    'was lost or stored twice, the replicas agree, and the group processed '
                    'every record. Exits with status 1 if a check fails.')
    chaos.add_argument('--duration', type=float, default=60.0, metavar='SECONDS')
    chaos.add_argument('--seed', type=int, help='seed for the fault plan (default: random, '
                                                'printed so a run can be repeated)')
    chaos.add_argument('--consumers', type=int, default=3,
                       help='consumer processes in the group')
    chaos.add_argument('--interval', type=float, default=3.0, metavar='SECONDS',
                       help='average time between two faults')
    chaos.add_argument('--dashboard-port', type=int, metavar='PORT',
                       help='also serve the dashboard for the cluster on this port')
    chaos.add_argument('--work-dir', help='keep logs and consumer output here (default: a '
                                          'temporary directory, kept only if a check fails)')

    # Started by `chaos` for each consumer process, not meant to be run by hand
    chaos_consumer = sub.add_parser('chaos-consumer')
    chaos_consumer.add_argument('--controller', default=DEFAULT_CONTROLLER_URL)
    chaos_consumer.add_argument('--topic', required=True)
    chaos_consumer.add_argument('--group', required=True)
    chaos_consumer.add_argument('--member-id', required=True)
    chaos_consumer.add_argument('--out-dir', required=True)
    chaos_consumer.add_argument('--poll-interval', type=float, default=0.2, metavar='SECONDS')
    return parser


def produce(args):
    """Write --count records through one idempotent producer."""
    if args.count < 1:
        raise ValueError(f'--count must be at least 1, got {args.count}')

    # An idempotent Producer, so retries never store a record twice
    producer = Producer(ClusterClient(args.controller), args.producer_id, args.sequence)

    # Write the value once per count and print each acknowledgement
    for _ in range(args.count):
        result = producer.produce(args.topic, args.value, key=args.key,
                                  partition=args.partition, acks=args.acks,
                                  retries=args.retries)
        print(json.dumps(result), flush=True)


def consume(args):
    """Print the records after the consumer position, or consume as a group member."""
    if args.group:
        # The group assigns the partitions and keeps the offsets in the controller
        given = [flag for flag, used in (('--partition', args.partition is not None),
                                         ('--consumer-id', args.consumer_id is not None),
                                         ('--commit', args.commit),
                                         ('--seek', args.seek is not None)) if used]
        if given:
            raise ValueError(f"--group can't be used with {', '.join(given)}: the group "
                             f'assigns the partitions and commits after each batch')
        consume_group(args)
        return
    if args.partition is None or args.consumer_id is None:
        raise ValueError('consume needs --partition and --consumer-id, or --group')

    consumer = Consumer(ClusterClient(args.controller), args.consumer_id, args.state_dir)
    if args.seek is not None:
        consumer.seek(args.topic, args.partition, args.seek)

    # Fetch and print the records
    records = consumer.fetch(args.topic, args.partition, args.limit)
    for record in records:
        print(json.dumps(record, ensure_ascii=False))

    # Commit only after printing, so a crash means the records are read again
    # (at-least-once, as docs/design.md promises)
    if args.commit and records:
        consumer.commit(args.topic, args.partition, records[-1]['offset'] + 1)


def consume_group(args):
    """Print records as a member of a consumer group, committing after each batch."""
    consumer = GroupConsumer(ClusterClient(args.controller), args.group, args.topic,
                             args.member_id)

    # Finish the current batch on SIGINT or SIGTERM, then leave the group
    stopping = threading.Event()
    signal.signal(signal.SIGINT, lambda signum, frame: stopping.set())
    signal.signal(signal.SIGTERM, lambda signum, frame: stopping.set())

    try:
        # poll() returns nothing while the controller is unreachable, so join first
        # to make that an error for a single poll
        if not args.follow:
            consumer.join()
        while True:
            records = consumer.poll(args.limit)
            for record in records:
                print(json.dumps(record, ensure_ascii=False), flush=True)
            # Commit only after printing, so after a crash or a rebalance the records
            # are read again (at-least-once)
            if records:
                consumer.commit(records)
            if not args.follow or stopping.is_set():
                break
            if not records:
                stopping.wait(args.poll_interval)
    finally:
        consumer.close()


def format_groups(groups):
    """Format the consumer groups as text."""
    if not groups:
        return 'no consumer groups'
    lines = []
    for name, group in groups.items():
        lines.append(f"group {name}   topic {group['topic']}   generation {group['generation']}")
        for member in group['members']:
            partitions = ','.join(str(partition) for partition in member['assignment']) or '-'
            lines.append(f"  {member['member_id']:<24}partitions {partitions:<10}"
                         f"heartbeat {member['seconds_since_heartbeat']:.1f}s ago")
        if not group['members']:
            lines.append('  no members')
        offsets = ' '.join(f'{partition}={offset}'
                           for partition, offset in group['offsets'].items())
        lines += [f"  committed offsets: {offsets or '-'}", '']
    return '\n'.join(lines).rstrip()


def parse_rule(words):
    """Turn ['drop', 'to=b2', 'probability=0.5'] into a rule dict for /faults."""
    rule = {'action': words[0]}
    for word in words[1:]:
        name, separator, text = word.partition('=')
        if not separator:
            raise ValueError(f'fault rule field {word!r} must look like KEY=VALUE')
        if name in ('probability', 'seconds'):
            try:
                rule[name] = float(text)
            except ValueError:
                raise ValueError(f'{name} must be a number, got {text!r}') from None
        else:
            rule[name] = text
    return rule


def faults(args):
    """Show, replace or clear the fault rules of one or all brokers."""
    client = ClusterClient(args.controller)
    broker_ids = list(client.metadata()['brokers']) if args.broker == 'all' else [args.broker]
    rules = [parse_rule(words) for words in args.rule] if args.rule else None

    # Apply the change to every chosen broker
    for broker_id in broker_ids:
        if args.clear:
            reply = client.set_faults(broker_id, [], args.seed)
        elif rules is not None:
            reply = client.set_faults(broker_id, rules, args.seed)
        elif args.seed is not None:
            # Only a new seed: keep the broker's current rules.
            reply = client.set_faults(broker_id, client.faults(broker_id)['rules'], args.seed)
        else:
            reply = client.faults(broker_id)
        print(json.dumps(reply))


def format_rule(rule):
    """Format a fault rule on one line."""
    text = f"{rule['action']} {rule['direction']}"
    if rule['direction'] == 'out':
        text += f" to={rule['to']}"
    text += f" path={rule['path']}"
    if rule['probability'] < 1:
        text += f" probability={rule['probability']:g}"
    if rule['action'] == 'delay':
        text += f" seconds={rule['seconds']:g}"
    return text


def format_status(status):
    """Format the cluster status as a text table."""
    # Header line with the state of every broker
    alive = set(status['alive_brokers'])
    broker_ids = list(status['brokers'])
    lines = ['brokers   ' + '   '.join(
        f"{broker_id} {'up' if broker_id in alive else 'DOWN'}" for broker_id in broker_ids), '']

    # Each cell is "records held / committed" in that broker's own log
    # The leader's cell is starred. A follower behind the leader has missed records
    rows = []
    for entry in status['partitions']:
        cells = []
        for broker_id in broker_ids:
            if broker_id not in entry['replicas']:
                cell = ''
            elif entry['replicas'][broker_id] is None:
                cell = 'down'
            else:
                log = entry['replicas'][broker_id]
                cell = f"{log['last_offset'] + 1}/{log['committed_offset'] + 1}"
                if broker_id == entry['leader']:
                    cell = '*' + cell
            cells.append(cell)
        rows.append((entry, cells))

    # Columns are at least 10 wide and grow to keep two spaces between cells
    width = max([10] + [len(cell) + 2 for _, cells in rows for cell in cells])
    lines.append(f"{'partition':<12}{'leader':<8}{'epoch':<7}"
                 + ''.join(f'{b:<{width}}' for b in broker_ids) + 'isr')
    for entry, cells in rows:
        name = f"{entry['topic']}:{entry['partition']}"
        epoch = '-' if entry['leader_epoch'] is None else str(entry['leader_epoch'])
        lines.append(f"{name:<12}{entry['leader'] or 'NONE':<8}{epoch:<7}"
                     + ''.join(f'{cell:<{width}}' for cell in cells)
                     + (','.join(entry['isr']) or '-'))

    lines += ['', 'cells: records held / committed on that broker; * = leader',
              'isr: replicas the controller counts as in sync with the leader']

    # Show the fault rules that are set
    active = {broker_id: rules for broker_id, rules in status.get('faults', {}).items() if rules}
    if active:
        lines += ['', 'fault rules:']
        for broker_id, rules in active.items():
            lines += [f'  {broker_id:<8}{format_rule(rule)}' for rule in rules]
    return '\n'.join(lines)


def show_status(args):
    """Print the cluster status once, or redraw it with --watch."""
    client = ClusterClient(args.controller)
    if args.watch is None:
        print(format_status(client.cluster_status()))
        return
    try:
        while True:
            try:
                text = format_status(client.cluster_status())
            except APIError as exc:
                text = f'error: {exc}'
            # Clear the screen and redraw at the top, like watch(1)
            print('\033[2J\033[H' + time.strftime('%H:%M:%S') + '\n\n' + text, flush=True)
            time.sleep(args.watch)
    except KeyboardInterrupt:
        pass


def run(args):
    """Run the chosen subcommand."""
    if args.command == 'controller':
        run_controller(load_config(args.config), args.host, args.port, args.heartbeat_timeout,
                       args.unclean_leader_election, args.group_session_timeout)
    elif args.command == 'broker':
        run_broker(args.id, load_config(args.config), args.controller, args.host, args.port,
                   args.data_dir)
    elif args.command == 'produce':
        produce(args)
    elif args.command == 'consume':
        consume(args)
    elif args.command == 'status':
        show_status(args)
    elif args.command == 'groups':
        print(format_groups(ClusterClient(args.controller).groups()['groups']))
    elif args.command == 'dashboard':
        run_dashboard(args.controller, args.host, args.port, args.chaos_file)
    elif args.command == 'faults':
        faults(args)
    elif args.command == 'bench':
        run_bench(args)
    elif args.command == 'demo':
        run_demo(args, format_status)
        if args.chaos and not chaos_test(args.chaos):
            sys.exit(1)
    elif args.command == 'chaos':
        run_chaos(args)
    elif args.command == 'chaos-consumer':
        run_consumer(args)


def main():
    """Parse the command line and run it, printing user errors without a traceback."""
    args = build_parser().parse_args()
    try:
        run(args)
    except (APIError, ValueError, OSError) as exc:
        # Mistakes a user can fix, so print the message without a traceback
        print(f'error: {exc}', file=sys.stderr)
        sys.exit(1)


if __name__ == '__main__':
    main()
