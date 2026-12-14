"""Chaos test: random network faults and crashes while producers and a consumer group
keep running, then a check that the cluster settles and kept its guarantees.
Run it with `python -m eventlog chaos --help`.
"""

import fcntl
import json
import os
import random
import shutil
import signal
import sys
import tempfile
import textwrap
import threading
import time
from collections import Counter
from pathlib import Path

from .bench import account, read_partition, replica_mismatches
from .client import ClusterClient, GroupConsumer
from .cluster import LocalCluster, wait_until
from .common import APIError
from .demo import ACKS, TOPIC, Writer


GROUP = 'chaos'
PARTITIONS = 6
WRITES_PER_SECOND_PER_PARTITION = 5
GROUP_SESSION_TIMEOUT_SECONDS = 3.0
STATUS_SECONDS = 2.0
CONVERGE_TIMEOUT_SECONDS = 90.0
# Slower than the dashboard's slowest refresh, so its last view shows the result
DASHBOARD_LINGER_SECONDS = 4.0
# How often each kind of fault is picked. Crashes are rarer than network trouble.
FAULT_WEIGHTS = {'delay': 3, 'drop': 3, 'lost-replies': 2, 'duplicate': 1,
                 'partition': 2, 'kill-broker': 2, 'kill-consumer': 2}


def plan_faults(seed, duration, interval, broker_ids, consumers):
    """Return the faults of a chaos run. The same arguments give the same plan.

    A fault starts every `interval` seconds or so, picked at random with
    FAULT_WEIGHTS, and lasts one to three intervals, so faults overlap. At most
    one broker is down at a time and at least one consumer keeps running.
    Network faults only name brokers, never the controller, so no broker is
    declared dead because of a rule.

    Args:
        seed: Seed for the random choices.
        duration: Seconds of chaos. Every fault has ended by then.
        interval: Average seconds between the starts of two faults.
        broker_ids: Ids of the brokers, e.g. ['b1', 'b2', 'b3'].
        consumers: Names of the consumer processes.

    Returns:
        list of dicts with kind, start, end, target and description, sorted by
        start. Network faults also have rules: broker id -> list of fault rules.
    """
    rng = random.Random(seed)
    faults = []
    broker_down_until = 0.0
    consumer_down_until = {}
    now = 0.0
    while True:
        now += rng.uniform(0.5 * interval, 1.5 * interval)
        # A fault in the last second would end almost as soon as it starts
        if now > duration - 1:
            return faults
        end = min(now + rng.uniform(interval, 3 * interval), duration)

        # Leave out the crashes that would break the limits above
        down = [consumer for consumer, until in consumer_down_until.items() if until > now]
        kinds = [kind for kind in FAULT_WEIGHTS
                 if not (kind == 'kill-broker' and broker_down_until > now)
                 and not (kind == 'kill-consumer' and len(down) >= len(consumers) - 1)]
        kind = rng.choices(kinds, [FAULT_WEIGHTS[kind] for kind in kinds])[0]

        broker = rng.choice(broker_ids)
        peers = [broker_id for broker_id in broker_ids if broker_id != broker]
        fault = {'kind': kind, 'start': round(now, 1), 'end': round(end, 1), 'target': broker}
        if kind == 'delay':
            peer = rng.choice(peers)
            # Above 1 second the delay outlasts the peer timeout, so the request fails
            seconds = round(rng.uniform(0.05, 1.5), 2)
            fault['rules'] = {broker: [{'action': 'delay', 'to': peer, 'seconds': seconds}]}
            fault['description'] = f'{broker} delays its requests to {peer} by {seconds:g}s'
        elif kind in ('drop', 'duplicate'):
            peer = rng.choice(peers)
            probability = round(rng.uniform(0.2, 0.6), 2)
            fault['rules'] = {broker: [{'action': kind, 'to': peer,
                                        'probability': probability}]}
            verb = 'drops' if kind == 'drop' else 'sends twice'
            fault['description'] = f'{broker} {verb} {probability:.0%} of its requests to {peer}'
        elif kind == 'lost-replies':
            probability = round(rng.uniform(0.2, 0.5), 2)
            fault['rules'] = {broker: [{'action': 'drop_response', 'direction': 'in',
                                        'path': '/produce', 'probability': probability}]}
            fault['description'] = (f'{broker} handles /produce but loses {probability:.0%} '
                                    f'of the replies')
        elif kind == 'partition':
            # A rule on each side, as in docs/usage.md (Fault injection)
            fault['rules'] = {broker: [{'action': 'drop', 'to': peer} for peer in peers]}
            fault['rules'].update({peer: [{'action': 'drop', 'to': broker}] for peer in peers})
            fault['description'] = (f"network partition: {broker} is cut off from "
                                    f"{', '.join(peers)} (all still reach the controller)")
        elif kind == 'kill-broker':
            broker_down_until = end
            fault['description'] = f'SIGKILL broker {broker}'
        else:
            consumer = rng.choice([consumer for consumer in consumers if consumer not in down])
            consumer_down_until[consumer] = end
            fault['target'] = consumer
            fault['description'] = f'SIGKILL consumer {consumer}'
        faults.append(fault)


def read_jsonl(path):
    """Return the JSON lines of a file, leaving out a torn last line. No file means no lines."""
    try:
        data = Path(path).read_bytes()
    except FileNotFoundError:
        return []
    return [json.loads(line) for line in data[:data.rfind(b'\n') + 1].splitlines()]


class ProcessedLog:
    """Output of the chaos consumers: a JSON line per processed record, a file per partition.

    process() is idempotent. A record whose (partition, offset) is already in the
    file is skipped, which is how the consumers cope with at-least-once delivery.
    Each write holds an exclusive flock on the file, so two consumers that both
    think they own a partition during a rebalance can't both store a record.
    """

    def __init__(self, directory, topic):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.topic = topic
        # Per partition: offsets found in the file, and how many of its bytes were read
        self._offsets = {}
        self._read_bytes = {}

    def path(self, partition):
        return self.directory / f'{self.topic}-{partition}.jsonl'

    def process(self, records, member_id):
        """Store each record that is not stored yet.

        Args:
            records: Records from GroupConsumer.poll, each with a partition key.
            member_id: Consumer that processed them, saved with each record.

        Returns:
            set of (partition, offset) of the records that were already stored.
        """
        by_partition = {}
        for record in records:
            by_partition.setdefault(record['partition'], []).append(record)

        repeated = set()
        for partition, batch in sorted(by_partition.items()):
            with self.path(partition).open('a+b') as out:
                # Released when the file is closed, or when the process dies
                fcntl.flock(out, fcntl.LOCK_EX)
                offsets = self._catch_up(partition, out)
                lines = []
                for record in batch:
                    if record['offset'] in offsets:
                        repeated.add((partition, record['offset']))
                        continue
                    offsets.add(record['offset'])
                    lines.append(json.dumps({'partition': partition, 'offset': record['offset'],
                                             'value': record['value'],
                                             'member': member_id}).encode() + b'\n')
                if lines:
                    data = b''.join(lines)
                    out.write(data)
                    out.flush()
                    os.fsync(out.fileno())
                    self._read_bytes[partition] += len(data)
        return repeated

    def read(self, partition):
        """Return the lines of a partition's file, in the order they were written."""
        return read_jsonl(self.path(partition))

    def _catch_up(self, partition, out):
        """Read what other processes wrote since the last call and return the stored offsets."""
        offsets = self._offsets.setdefault(partition, set())
        start = self._read_bytes.get(partition, 0)
        out.seek(start)
        data = out.read()

        # A process killed in the middle of a write leaves half a line at the end.
        # It never committed that record, so the record is delivered again.
        complete = data.rfind(b'\n') + 1
        if complete < len(data):
            out.truncate(start + complete)
        for line in data[:complete].splitlines():
            offsets.add(json.loads(line)['offset'])
        self._read_bytes[partition] = start + complete
        return offsets


def check_consumed(stored, processed, deliveries):
    """Compare what the consumer group processed and received with the committed log.

    Args:
        stored: partition -> committed records, as read from the leader.
        processed: partition -> lines of its ProcessedLog file, in file order.
        deliveries: member id -> its delivery lines, in the order it got them.

    Returns:
        dict of counts: processed, missing, twice, wrong (bad value),
        out_of_order, deliveries, redeliveries (already processed) and gaps
        (offsets skipped within one generation of one process).
    """
    counts = Counter()
    for partition, records in stored.items():
        values = {record['offset']: record['value'] for record in records}
        offsets = [line['offset'] for line in processed.get(partition, [])]
        seen = Counter(offsets)
        counts['processed'] += len(offsets)
        counts['missing'] += sum(1 for offset in values if offset not in seen)
        counts['twice'] += sum(count - 1 for count in seen.values())
        counts['wrong'] += sum(1 for line in processed.get(partition, [])
                               if values.get(line['offset'], object()) != line['value'])
        # Records are first processed in log order, so each line follows the one before
        counts['out_of_order'] += sum(1 for previous, offset in zip([-1] + offsets, offsets)
                                      if offset != previous + 1)

    for lines in deliveries.values():
        last = {}
        for line in lines:
            counts['deliveries'] += 1
            counts['redeliveries'] += line['duplicate']
            # A rebalance starts again from the committed offset, so offsets may go
            # back, but they must never skip ahead
            key = (line['run'], line['generation'], line['partition'])
            if key in last and line['offset'] > last[key] + 1:
                counts['gaps'] += 1
            last[key] = line['offset']

    names = ('processed', 'missing', 'twice', 'wrong', 'out_of_order', 'deliveries',
             'redeliveries', 'gaps')
    return {name: counts[name] for name in names}


def run_consumer(args):
    """Run one chaos consumer process until SIGTERM (`python -m eventlog chaos-consumer`).

    Polls as a member of the group, stores each record in the ProcessedLog
    unless it is there already, writes a delivery line per record, and commits.
    """
    consumer = GroupConsumer(ClusterClient(args.controller), args.group, args.topic,
                             args.member_id, report_stats=True)
    out_dir = Path(args.out_dir)
    sink = ProcessedLog(out_dir / 'processed', args.topic)
    (out_dir / 'deliveries').mkdir(parents=True, exist_ok=True)
    run = os.getpid()

    # Finish the current batch on SIGINT or SIGTERM, then leave the group
    stopping = threading.Event()
    signal.signal(signal.SIGINT, lambda signum, frame: stopping.set())
    signal.signal(signal.SIGTERM, lambda signum, frame: stopping.set())

    with (out_dir / 'deliveries' / f'{args.member_id}.jsonl').open('a') as deliveries:
        try:
            while not stopping.is_set():
                try:
                    records = consumer.poll()
                    if not records:
                        stopping.wait(args.poll_interval)
                        continue
                    generation = consumer.generation
                    repeated = sink.process(records, args.member_id)
                    for record in records:
                        key = (record['partition'], record['offset'])
                        deliveries.write(json.dumps({
                            'run': run, 'generation': generation, 'partition': key[0],
                            'offset': key[1], 'duplicate': key in repeated}) + '\n')
                    deliveries.flush()

                    # Commit only after processing, so a crash before this line means
                    # the records are delivered again
                    consumer.commit(records)
                except APIError as exc:
                    # Keep going like a real consumer would; the error ends up in its log
                    print(f'{args.member_id}: {exc}', file=sys.stderr, flush=True)
                    stopping.wait(args.poll_interval)
        finally:
            consumer.close()


class ChaosTest:
    """Run one chaos test on a fresh local cluster, then check and print the result."""

    def __init__(self, duration, seed, consumers, interval, dashboard_port=None, work_dir=None):
        self.duration = duration
        self.seed = seed
        self.interval = interval
        self.dashboard_port = dashboard_port
        # Consumer process names. Like a Kafka consumer without a static group
        # instance id, each start joins the group under a new member id.
        self.slots = [f'c{number}' for number in range(1, consumers + 1)]
        self.members = {}
        self.starts = Counter()
        self.keep_dir = work_dir is not None
        self.work_dir = Path(work_dir or tempfile.mkdtemp(prefix='eventlog-chaos-'))
        self.out_dir = self.work_dir / 'consumers'
        self.cluster = None
        self.writer = None
        self.started = None
        self.active = []
        self.injected = Counter()
        # (name, process) of every process that exited without the test stopping it
        self.crashed = []
        # Partitions seen with too few in-sync replicas for a write, or with no leader
        self.refusing = set()
        self.offline = set()
        self.ended = None
        self.converge_seconds = None
        # Only a run that gets through every check removes its logs
        self.passed = False
        # What the dashboard shows of the run: see publish()
        self.timeline_path = self.work_dir / 'chaos.json'
        self.phase = 'starting'
        self.plan = []
        self.events = []
        self.checks = None

    def log(self, text, kind='note', fault=None, record=True):
        """Print a line of the timeline, stamped with seconds since the chaos started.

        Unless record is False, the line also goes to the dashboard's timeline as
        an event of this kind (start, end or note), with the fault kind if any.
        """
        elapsed = 0.0 if self.started is None else time.monotonic() - self.started
        print(f'[{elapsed:6.1f}s] {text}', flush=True)
        if record:
            self.events.append({'t': round(elapsed, 1), 'kind': kind,
                                'fault': fault and fault['kind'], 'text': text.strip()})
            self.publish()

    def set_phase(self, phase):
        self.phase = phase
        self.publish()

    def publish(self):
        """Write the run's state to chaos.json for the dashboard's chaos panel.

        The file is replaced in one step, so a reader never sees half of it.
        """
        state = {'seed': self.seed, 'duration': self.duration, 'interval': self.interval,
                 'phase': self.phase,
                 # Wall-clock time the chaos started, so the page can show elapsed time
                 'started_at': None if self.started is None
                 else time.time() - (time.monotonic() - self.started),
                 'plan': self.plan, 'events': self.events, 'checks': self.checks,
                 'converge_seconds': self.converge_seconds}
        temporary = self.timeline_path.with_suffix('.tmp')
        try:
            temporary.write_text(json.dumps(state))
            os.replace(temporary, self.timeline_path)
        except OSError as exc:
            print(f'could not write {self.timeline_path}: {exc}', file=sys.stderr, flush=True)

    def run(self):
        """Run the whole test and return True if every check passed."""
        self.start()
        faults = plan_faults(self.seed, self.duration, self.interval,
                             list(self.cluster.broker_urls), self.slots)
        self.plan = [{key: fault[key] for key in ('kind', 'start', 'end', 'target',
                                                  'description')} for fault in faults]
        print(f'Chaos for {self.duration:g}s: {len(faults)} faults planned from seed '
              f'{self.seed}, about one every {self.interval:g}s.\n', flush=True)

        # Start and end every fault on time, printing the status in between
        steps = [(fault['start'], 1, fault) for fault in faults] + \
                [(fault['end'], 0, fault) for fault in faults]
        steps.sort(key=lambda step: step[:2])
        self.started = time.monotonic()
        self.set_phase('chaos')
        next_status = 0.0
        for at, starting, fault in steps + [(self.duration, None, None)]:
            while (elapsed := time.monotonic() - self.started) < at:
                if elapsed >= next_status:
                    self.print_status()
                    next_status = elapsed + STATUS_SECONDS
                time.sleep(min(0.1, max(0.0, at - elapsed)))
            if fault is None:
                break
            if starting:
                self.start_fault(fault)
            else:
                self.end_fault(fault)

        # The chaos never touches the controller, and nothing works without it
        if not self.cluster.running('controller'):
            code = self.cluster.processes['controller'].returncode
            self.log(f'the controller exited with code {code} during the chaos '
                     f'(see logs/controller.log), so the cluster cannot recover')
            self.set_phase('failed')
            return False
        self.end_chaos()
        self.wait_for_convergence()
        self.set_phase('verifying')
        self.passed = self.verify()
        self.set_phase('passed' if self.passed else 'failed')
        return self.passed

    def start(self):
        """Start the cluster, the consumer processes, the producers and the dashboard."""
        print('Chaos test\n----------', flush=True)
        topics = {TOPIC: {'partitions': PARTITIONS, 'replication_factor': 3}}
        self.cluster = LocalCluster(3, topics, work_dir=self.work_dir,
                                    group_session_timeout=GROUP_SESSION_TIMEOUT_SECONDS)
        self.cluster.start()
        self.publish()
        print(f'Cluster: 3 brokers, topic {TOPIC} with {PARTITIONS} partitions on all three, '
              f'acks={ACKS}. Producers: one thread per partition, '
              f'{WRITES_PER_SECOND_PER_PARTITION} writes/s each. Consumer group {GROUP!r}: '
              f"{len(self.slots)} processes ({', '.join(self.slots)}), each joining under a "
              f'new member id when it is restarted.')
        print(f'Work directory (logs, consumer output): {self.work_dir}', flush=True)

        if self.dashboard_port is not None:
            self.cluster.start_process('dashboard', 'dashboard', '--controller',
                                       self.cluster.controller_url,
                                       '--port', str(self.dashboard_port),
                                       '--chaos-file', str(self.timeline_path))
            print(f'Dashboard: http://127.0.0.1:{self.dashboard_port}', flush=True)

        for slot in self.slots:
            self.start_consumer(slot)
        wait_until(lambda: self.group_problems() == [], 30, 'every consumer to join the group')
        self.writer = Writer(self.cluster, PARTITIONS, WRITES_PER_SECOND_PER_PARTITION,
                             report_stats=True)
        self.writer.start()

    def start_consumer(self, slot):
        """Start a consumer process under a new member id and return the id."""
        self.starts[slot] += 1
        member_id = f'{slot}-{self.starts[slot]}'
        self.members[slot] = member_id
        self.cluster.start_process(slot, 'chaos-consumer',
                                   '--controller', self.cluster.controller_url,
                                   '--topic', TOPIC, '--group', GROUP,
                                   '--member-id', member_id, '--out-dir', str(self.out_dir))
        return member_id

    def start_fault(self, fault):
        self.injected[fault['kind']] += 1
        self.log(f"START {fault['kind']}: {fault['description']} (until {fault['end']:g}s)",
                 'start', fault)
        if 'rules' in fault:
            self.active.append(fault)
            self.apply_rules()
        elif not self.cluster.running(fault['target']):
            # It is down before the planned kill, so it exited on its own
            self.record_crash(fault['target'])
        elif fault['kind'] == 'kill-broker':
            self.cluster.kill_broker(fault['target'])
        else:
            self.cluster.kill_process(fault['target'])
            self.log(f"       {self.members[fault['target']]} stays in the group until its "
                     f'{GROUP_SESSION_TIMEOUT_SECONDS:g}s session times out')

    def end_fault(self, fault):
        if 'rules' in fault:
            self.active.remove(fault)
            self.apply_rules()
            what = 'network healed' if fault['kind'] == 'partition' else 'rules removed'
        elif fault['kind'] == 'kill-broker':
            self.check_killed(fault['target'])
            self.cluster.start_broker(fault['target'])
            # A restarted broker starts with an empty rule table
            self.apply_rules()
            what = f"restarted broker {fault['target']} on its old data directory"
        else:
            self.check_killed(fault['target'])
            member_id = self.start_consumer(fault['target'])
            what = f"restarted consumer {fault['target']}, it joins as {member_id}"
        self.log(f"END   {fault['kind']}: {what}", 'end', fault)

    def check_killed(self, name):
        """Record a crash if a process ended with anything but the planned SIGKILL."""
        if self.cluster.processes[name].returncode != -signal.SIGKILL:
            self.record_crash(name)

    def record_crash(self, name):
        """Record that a process exited without the test stopping it, once per process."""
        process = self.cluster.processes[name]
        if any(crashed is process for _, crashed in self.crashed):
            return
        self.crashed.append((name, process))
        self.log(f'{name} exited on its own with code {process.returncode} '
                 f'(see logs/{name}.log)')

    def restart_exited(self):
        """Restart every broker and consumer that is down, recording each one as a crash.

        Call it once every planned kill has ended, so nothing should be down.
        """
        for broker_id in self.cluster.broker_urls:
            if not self.cluster.running(broker_id):
                self.record_crash(broker_id)
                self.cluster.start_broker(broker_id)
                self.log(f'restarted broker {broker_id}')
        for slot in self.slots:
            if not self.cluster.running(slot):
                self.record_crash(slot)
                self.log(f'restarted consumer {slot} as {self.start_consumer(slot)}')

    def apply_rules(self):
        """Give every running broker the rules of all active network faults."""
        for broker_id in self.cluster.broker_urls:
            if not self.cluster.running(broker_id):
                continue
            rules = [rule for fault in self.active for rule in fault['rules'].get(broker_id, [])]
            # Retry for a moment, so one lost request doesn't skip or leave a fault
            try:
                wait_until(lambda: self.cluster.client.set_faults(broker_id, rules, self.seed),
                           5, f'{broker_id} to take its fault rules')
            except TimeoutError as exc:
                self.log(f'could not set the fault rules of {broker_id}: {exc}')

    def print_status(self):
        """Print one line with the counts so far, the group and anything that is down."""
        try:
            status = self.cluster.client.cluster_status()
            groups = self.cluster.client.groups()['groups']
            stats = self.cluster.client.stats()['topics'].get(TOPIC, {})
        except APIError as exc:
            self.log(f'status unavailable: {exc}', record=False)
            return

        # Sum the leaders' log ends and committed offsets, and note short ISRs. A
        # leader that was just killed doesn't answer until the controller replaces it,
        # so use the furthest replica that does.
        logged = committed = 0
        short = []
        for entry in status['partitions']:
            logs = [log for log in entry['replicas'].values() if log is not None]
            leader_log = entry['replicas'].get(entry['leader'])
            if leader_log is not None:
                logs = [leader_log]
            logged += max((log['last_offset'] + 1 for log in logs), default=0)
            committed += max((log['committed_offset'] + 1 for log in logs), default=0)
            if entry['leader'] is None:
                short.append(f"{entry['partition']}=no leader")
                self.offline.add(entry['partition'])
            elif len(entry['isr']) < ACKS:
                short.append(f"{entry['partition']}={','.join(entry['isr'])}")
                self.refusing.add(entry['partition'])

        group = groups.get(GROUP, {'generation': '-', 'members': [], 'offsets': {}})
        members = ' '.join(f"{member['member_id']}:"
                           f"{','.join(str(p) for p in member['assignment']) or '-'}"
                           for member in group['members'])
        with self.writer.lock:
            produced, acked, failed = (self.writer.attempts, len(self.writer.acked),
                                       len(self.writer.failed))
        line = (f'produced {produced} acked {acked} failed {failed} | logged {logged} '
                f'committed {committed} consumed {sum(group["offsets"].values())} '
                f"(delivered {sum(entry['consumed'] for entry in stats.values())}) | "
                f"group gen {group['generation']} [{members}]")
        if short:
            line += ' | writes refused, ISR < acks: ' + ' '.join(short)
        down = [name for name in [*self.cluster.broker_urls, *self.slots]
                if not self.cluster.running(name)]
        if down:
            line += ' | down: ' + ','.join(down)
        self.log(line, record=False)

    def end_chaos(self):
        """Clear every rule, restart whatever is down, and stop the producers."""
        self.log('chaos over: clearing all fault rules, restarting anything down, '
                 'stopping the producers')
        self.ended = time.monotonic()
        self.set_phase('converging')
        self.active = []
        self.restart_exited()
        self.apply_rules()

        self.writer.stop()
        self.writer.producer.flush_stats()
        self.print_status()

    def group_problems(self):
        """Return why the consumer group is not stable yet, or an empty list."""
        group = self.cluster.client.groups()['groups'].get(GROUP)
        if group is None:
            return ['the group does not exist yet']
        members = [member['member_id'] for member in group['members']]
        assigned = sorted(p for member in group['members'] for p in member['assignment'])
        problems = []
        if sorted(members) != sorted(self.members.values()):
            problems.append(f"group members are {', '.join(members) or 'none'}")
        if assigned != list(range(PARTITIONS)):
            problems.append(f'assigned partitions are {assigned}')
        return problems

    def convergence_problems(self):
        """Return why the cluster has not converged yet, or an empty list."""
        status = self.cluster.client.cluster_status()
        offsets = self.cluster.client.group_offsets(GROUP)['offsets']
        problems = self.group_problems()
        for entry in status['partitions']:
            name = f"{entry['topic']}:{entry['partition']}"
            leader_log = entry['replicas'].get(entry['leader'])
            if leader_log is None:
                problems.append(f'{name} has no reachable leader')
                continue
            if entry['isr'] != list(entry['replicas']):
                problems.append(f"{name} ISR is {','.join(entry['isr'])}")
            # Every replica holds and has committed the leader's whole log
            for broker_id, log in entry['replicas'].items():
                if log != {'last_offset': leader_log['last_offset'],
                           'committed_offset': leader_log['last_offset']}:
                    problems.append(f'{name} on {broker_id} is at {log}, the leader holds '
                                    f"{leader_log['last_offset'] + 1} records")
            # The group has processed and committed everything
            end = leader_log['committed_offset'] + 1
            if offsets.get(str(entry['partition']), 0) != end:
                problems.append(f"{name} group offset {offsets.get(str(entry['partition']), 0)}"
                                f' is behind the log end {end}')
        problems += [f'{broker_id} still has fault rules'
                     for broker_id, rules in status['faults'].items() if rules]
        return problems

    def wait_for_convergence(self):
        """Wait for a full ISR, equal replicas and a caught-up, stable group."""
        self.log('waiting for the cluster to converge')
        while True:
            try:
                problems = self.convergence_problems()
            except APIError as exc:
                problems = [str(exc)]
            if not problems:
                self.converge_seconds = time.monotonic() - self.ended
                self.log(f'converged {self.converge_seconds:.1f}s after the chaos ended')
                return
            if time.monotonic() - self.ended > CONVERGE_TIMEOUT_SECONDS:
                self.log(f'did not converge within {CONVERGE_TIMEOUT_SECONDS:g}s:')
                for problem in problems:
                    print(f'    {problem}', flush=True)
                return
            time.sleep(0.25)

    def verify(self):
        """Check every guarantee, print the report and return True if all of them hold."""
        client = self.cluster.client
        stored = {partition: read_partition(client, TOPIC, partition)
                  for partition in range(PARTITIONS)}
        counts = account(*self.writer.snapshot(), stored)

        # Stop the consumers so their files are complete, then read them
        for slot in self.slots:
            if not self.cluster.running(slot):
                self.record_crash(slot)
            self.cluster.stop_process(slot)
        sink = ProcessedLog(self.out_dir / 'processed', TOPIC)
        processed = {partition: sink.read(partition) for partition in range(PARTITIONS)}
        deliveries = {path.stem: read_jsonl(path)
                      for path in (self.out_dir / 'deliveries').glob('*.jsonl')}
        consumed = check_consumed(stored, processed, deliveries)

        # Once the brokers stop, their partition files can be compared directly
        routes = {key: client.route(*key) for key in self.cluster.partitions()}
        for broker_id in self.cluster.broker_urls:
            if not self.cluster.running(broker_id):
                self.record_crash(broker_id)
            self.cluster.stop_broker(broker_id)
        mismatches = replica_mismatches(
            {broker_id: self.cluster.data_dir(broker_id) for broker_id in self.cluster.broker_urls},
            routes)

        self.report(counts, consumed, mismatches)
        crashed = {name for name, _ in self.crashed}
        checks = [
            ('no acknowledged record lost', counts['lost'] == 0),
            ('no record stored twice', counts['duplicates'] == 0 and counts['unexpected'] == 0),
            ('all replicas of each partition hold the same committed log', mismatches == 0),
            ('every committed record processed at least once, and exactly once in the output',
             consumed['missing'] == 0 and consumed['twice'] == 0 and consumed['wrong'] == 0),
            ('records processed in offset order, without gaps',
             consumed['out_of_order'] == 0 and consumed['gaps'] == 0),
            ('the cluster converged after the chaos', self.converge_seconds is not None),
            ('no broker exited on its own', not crashed & set(self.cluster.broker_urls)),
            ('no consumer process exited on its own', not crashed & set(self.slots)),
        ]
        self.checks = [{'name': name, 'ok': ok} for name, ok in checks]
        print('\nChecks')
        for name, ok in checks:
            print(f"  {'PASS' if ok else 'FAIL'}  {name}")
        passed = all(ok for _, ok in checks)
        print('\n' + ('Every check passed.' if passed else 'Some checks FAILED.'), flush=True)
        return passed

    def report(self, counts, consumed, mismatches):
        writer = self.writer
        refused = sum(count for reason, count in writer.errors.items()
                      if reason.startswith('not enough replicas'))
        faults = ', '.join(f'{kind} {self.injected[kind]}' for kind in FAULT_WEIGHTS
                           if self.injected[kind])
        converge = 'did not converge' if self.converge_seconds is None \
            else f'{self.converge_seconds:.1f}s'
        print('\nResults')
        print(f"  acknowledged writes:                     {counts['acknowledged']}")
        print(f"  writes that gave up (outcome unknown):   {counts['failed']}, of which "
              f"{counts['failed_but_stored']} were stored anyway")
        for reason, count in writer.errors.most_common():
            print(f'      {count:5} x {reason}')
        print(f'  retries answered as duplicates:          {writer.duplicate_replies} '
              f'(producer idempotence, no second copy stored)')
        print(f"  records in the committed log:            {counts['stored']}")
        print(f"  acknowledged but missing:                {counts['lost']}")
        print(f"  stored more than once:                   {counts['duplicates']}")
        print(f'  partitions whose replicas differ:        {mismatches}')
        print(f"  records in the consumer output:          {consumed['processed']} "
              f"(missing {consumed['missing']}, twice {consumed['twice']}, "
              f"wrong value {consumed['wrong']})")
        print(f"  deliveries to consumers:                 {consumed['deliveries']}, of which "
              f"{consumed['redeliveries']} redeliveries skipped by the idempotent consumer")
        print(f"  out of order / gaps:                     {consumed['out_of_order']} / "
              f"{consumed['gaps']}")
        print(f"  faults injected:                         {faults or 'none'}")
        print(f'  time to converge after the chaos:        {converge}')
        print(f"  partitions seen with ISR < acks:         {_partition_list(self.refusing)}")
        print(f"  partitions seen with no leader:          {_partition_list(self.offline)}")

        # Only say what this run's counters show
        notes = []
        if refused:
            notes.append(f'{refused} writes gave up because the leader had fewer than '
                         f'acks={ACKS} in-sync replicas and refused them (CP: no write that '
                         f'one more failure could lose).')
        if self.offline:
            notes.append(f'{len(self.offline)} partition(s) had no leader for a while rather '
                         f'than electing a replica that may lack committed records.')
        if consumed['redeliveries']:
            notes.append(f"The consumers skipped {consumed['redeliveries']} redelivered "
                         f'records they had already processed.')
        if notes:
            print()
            print(textwrap.fill(' '.join(notes), width=88))

    def close(self):
        """Stop every process, and remove the work directory unless it is still needed."""
        if self.writer is not None:
            self.writer.stop_event.set()
        if self.cluster is not None:
            if self.dashboard_port is not None and self.cluster.running('dashboard'):
                # Give the page time to show the result before the dashboard stops
                time.sleep(DASHBOARD_LINGER_SECONDS)
            self.cluster.stop()
        if self.keep_dir or not self.passed:
            print(f'Logs and consumer output are in {self.work_dir}', flush=True)
        else:
            shutil.rmtree(self.work_dir, ignore_errors=True)


def _partition_list(partitions):
    return ', '.join(f'{TOPIC}:{partition}' for partition in sorted(partitions)) or 'none'


def chaos_test(duration, seed=None, consumers=3, interval=3.0, dashboard_port=None,
               work_dir=None):
    """Run a chaos test on a fresh local cluster and print its timeline and report.

    Args:
        duration: Seconds of chaos.
        seed: Seed for the fault plan. None picks one, which is printed.
        consumers: Number of consumer processes in the group.
        interval: Average seconds between two faults.
        dashboard_port: If given, also serve the dashboard on this port.
        work_dir: Directory for logs and consumer output, kept afterwards. By
            default a temporary one, removed unless a check fails.

    Returns:
        True if every check passed.

    Raises:
        ValueError: If an argument is out of range.
    """
    if duration <= 0 or interval <= 0:
        raise ValueError('--duration and --interval must be positive')
    if consumers < 1:
        raise ValueError('--consumers must be at least 1')
    if seed is None:
        seed = random.randrange(1_000_000)

    # SIGTERM gets the same cleanup as Ctrl-C, so close() stops every process
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    test = ChaosTest(duration, seed, consumers, interval, dashboard_port, work_dir)
    try:
        return test.run()
    except KeyboardInterrupt:
        print("\nInterrupted. Stopping the cluster.", file=sys.stderr, flush=True)
        raise SystemExit(130)
    finally:
        test.close()


def run_chaos(args):
    """Entry point for `python -m eventlog chaos`. Exits with status 1 if a check fails."""
    if not chaos_test(args.duration, args.seed, args.consumers, args.interval,
                      args.dashboard_port, args.work_dir):
        raise SystemExit(1)
