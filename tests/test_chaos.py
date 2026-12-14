"""Tests for the chaos test: fault plan, idempotent consumer output, checks and a short run."""

import contextlib
import io
import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from eventlog.chaos import ChaosTest, ProcessedLog, check_consumed, plan_faults
from eventlog.demo import error_reason


ROOT = Path(__file__).resolve().parents[1]
BROKERS = ['b1', 'b2', 'b3']
CONSUMERS = ['c1', 'c2', 'c3']


def record(partition, offset):
    """Build a record as GroupConsumer.poll returns it."""
    return {'partition': partition, 'offset': offset, 'key': None,
            'value': f'{partition}/{offset};', 'timestamp': 1.0}


def delivery(offset, duplicate=False, run=1, generation=1, partition=0):
    """Build a line of a consumer's delivery file."""
    return {'run': run, 'generation': generation, 'partition': partition, 'offset': offset,
            'duplicate': duplicate}


class PlanTests(unittest.TestCase):
    """plan_faults is deterministic and keeps to its limits."""

    def test_same_seed_gives_the_same_plan(self):
        first = plan_faults(42, 60, 3, BROKERS, CONSUMERS)

        self.assertEqual(first, plan_faults(42, 60, 3, BROKERS, CONSUMERS))
        self.assertNotEqual(first, plan_faults(43, 60, 3, BROKERS, CONSUMERS))
        self.assertGreater(len(first), 10)

    def test_plans_keep_to_their_limits(self):
        for seed in range(30):
            faults = plan_faults(seed, 60, 1.5, BROKERS, CONSUMERS)
            with self.subTest(seed=seed):
                self.assertEqual(sorted(faults, key=lambda f: f['start']), faults)
                for fault in faults:
                    self.assertLess(fault['start'], fault['end'])
                    self.assertLessEqual(fault['end'], 60)
                    # Rules only name brokers, never the controller or '*'
                    for broker_id, rules in fault.get('rules', {}).items():
                        self.assertIn(broker_id, BROKERS)
                        for rule in rules:
                            if rule.get('direction', 'out') == 'out':
                                self.assertIn(rule['to'], BROKERS)

                # Never two brokers down at once, and one consumer always runs
                kills = [f for f in faults if f['kind'] == 'kill-broker']
                for before, after in zip(kills, kills[1:]):
                    self.assertLessEqual(before['end'], after['start'])
                consumer_kills = [f for f in faults if f['kind'] == 'kill-consumer']
                for fault in consumer_kills:
                    down = [other for other in consumer_kills
                            if other['start'] <= fault['start'] < other['end']]
                    self.assertLess(len(down), len(CONSUMERS))

    def test_partition_cuts_both_directions(self):
        faults = [f for seed in range(20) for f in plan_faults(seed, 60, 3, BROKERS, CONSUMERS)
                  if f['kind'] == 'partition']
        self.assertTrue(faults)
        for fault in faults:
            victim = fault['target']
            others = [b for b in BROKERS if b != victim]
            self.assertEqual(sorted(others), sorted(rule['to'] for rule in fault['rules'][victim]))
            for other in others:
                self.assertEqual([{'action': 'drop', 'to': victim}], fault['rules'][other])

    def test_one_consumer_is_never_killed(self):
        for seed in range(10):
            kinds = {f['kind'] for f in plan_faults(seed, 60, 1, BROKERS, ['c1'])}
            self.assertNotIn('kill-consumer', kinds)


class ProcessedLogTests(unittest.TestCase):
    """The idempotent consumer output."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)

    def test_redelivered_records_are_stored_once_across_processes(self):
        # Two objects stand for two consumer processes sharing the directory
        first = ProcessedLog(self.directory, 'events')
        second = ProcessedLog(self.directory, 'events')

        self.assertEqual(set(), first.process([record(0, 0), record(0, 1), record(1, 0)], 'a'))
        # The second consumer gets 0:1 again after a rebalance, plus a new record
        self.assertEqual({(0, 1)}, second.process([record(0, 1), record(0, 2)], 'b'))
        self.assertEqual({(0, 2)}, first.process([record(0, 2)], 'a'))

        self.assertEqual([(0, 'a'), (1, 'a'), (2, 'b')],
                         [(line['offset'], line['member']) for line in first.read(0)])
        self.assertEqual(['1/0;'], [line['value'] for line in first.read(1)])

    def test_torn_last_line_is_dropped_and_the_record_stored_again(self):
        sink = ProcessedLog(self.directory, 'events')
        sink.process([record(0, 0)], 'a')
        # A consumer killed in the middle of a write left half a line
        with sink.path(0).open('ab') as out:
            out.write(b'{"partition": 0, "offset": 1, "val')

        self.assertEqual([0], [line['offset'] for line in sink.read(0)])
        restarted = ProcessedLog(self.directory, 'events')
        self.assertEqual(set(), restarted.process([record(0, 1)], 'b'))
        self.assertEqual([0, 1], [line['offset'] for line in restarted.read(0)])


class CheckConsumedTests(unittest.TestCase):
    """Comparing the consumer output and deliveries with the committed log."""

    def setUp(self):
        self.stored = {0: [record(0, offset) for offset in range(4)],
                       1: [record(1, offset) for offset in range(2)]}

    def output(self, partition, offsets, value=None):
        return [{'partition': partition, 'offset': offset,
                 'value': value or f'{partition}/{offset};', 'member': 'a'} for offset in offsets]

    def test_clean_run_with_a_rebalance(self):
        processed = {0: self.output(0, range(4)), 1: self.output(1, range(2))}
        # a read 0:0-0:2, the group rebalanced and it read 0:1 again from the commit
        deliveries = {'a': [delivery(0), delivery(1), delivery(2),
                            delivery(1, True, generation=2), delivery(2, True, generation=2),
                            delivery(3, generation=2)],
                      'b': [delivery(0, partition=1), delivery(1, partition=1)]}

        counts = check_consumed(self.stored, processed, deliveries)

        self.assertEqual({'processed': 6, 'missing': 0, 'twice': 0, 'wrong': 0,
                          'out_of_order': 0, 'deliveries': 8, 'redeliveries': 2, 'gaps': 0},
                         counts)

    def test_missing_twice_wrong_out_of_order_and_gaps_are_counted(self):
        processed = {0: self.output(0, [0, 2, 1, 2]), 1: self.output(1, [0], value='other')}
        # Offset 2 follows 0 in the same generation of the same process
        deliveries = {'a': [delivery(0), delivery(2)]}

        counts = check_consumed(self.stored, processed, deliveries)

        self.assertEqual((2, 1, 1, 2, 1),
                         (counts['missing'], counts['twice'], counts['wrong'],
                          counts['out_of_order'], counts['gaps']))


def sleeper():
    return subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])


def exited(code):
    process = subprocess.Popen([sys.executable, '-c', f'raise SystemExit({code})'])
    process.wait()
    return process


class FakeCluster:
    """Just enough of LocalCluster for the crash checks, with real child processes."""

    def __init__(self):
        self.broker_urls = {'b1': 'http://127.0.0.1:1'}
        self.controller_url = 'http://127.0.0.1:2'
        self.processes = {}

    def running(self, name):
        return name in self.processes and self.processes[name].poll() is None

    def start_process(self, name, *arguments):
        self.processes[name] = sleeper()

    def start_broker(self, name):
        self.processes[name] = sleeper()

    def kill_process(self, name):
        self.processes[name].kill()
        self.processes[name].wait()

    def stop(self):
        for process in self.processes.values():
            process.kill()
            process.wait()


class CrashDetectionTests(unittest.TestCase):
    """Processes that exit on their own are counted, planned kills are not."""

    def test_crashes_before_a_planned_kill_and_between_faults_are_recorded(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        cluster = FakeCluster()
        self.addCleanup(cluster.stop)
        test = ChaosTest(10, 1, 2, 1.0, work_dir=temporary.name)
        test.cluster = cluster
        test.members = {'c1': 'c1-1', 'c2': 'c2-1'}
        cluster.processes.update(b1=exited(1), c1=exited(3), c2=sleeper())

        with contextlib.redirect_stdout(io.StringIO()):
            # c1 is already gone when its planned kill starts, c2 is killed as planned
            for slot in ('c1', 'c2'):
                fault = {'kind': 'kill-consumer', 'target': slot, 'description': '', 'end': 1}
                test.start_fault(fault)
                test.end_fault(fault)
            # b1 died without a fault, so it is found when the chaos ends
            test.restart_exited()

        self.assertEqual([('c1', 3), ('b1', 1)],
                         [(name, process.returncode) for name, process in test.crashed])
        self.assertTrue(all(cluster.running(name) for name in ('b1', 'c1', 'c2')))


class TimelineTests(unittest.TestCase):
    """chaos.json, which the dashboard's chaos panel shows."""

    def test_log_lines_phases_and_checks_are_published(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        test = ChaosTest(10, 5, 2, 1.0, work_dir=temporary.name)
        test.started = time.monotonic()
        fault = {'kind': 'drop', 'start': 1.0, 'end': 2.0, 'target': 'b1', 'description': 'x'}
        test.plan = [fault]

        with contextlib.redirect_stdout(io.StringIO()):
            test.set_phase('chaos')
            test.log('START drop: x', 'start', fault)
            test.log('status line', record=False)
            test.log('a note')
        test.checks = [{'name': 'no acknowledged record lost', 'ok': True}]
        test.set_phase('passed')

        state = json.loads((Path(temporary.name) / 'chaos.json').read_text())
        self.assertEqual(('passed', 5, 10, [fault]),
                         (state['phase'], state['seed'], state['duration'], state['plan']))
        self.assertEqual([('start', 'drop', 'START drop: x'), ('note', None, 'a note')],
                         [(e['kind'], e['fault'], e['text']) for e in state['events']])
        self.assertEqual(test.checks, state['checks'])
        self.assertAlmostEqual(time.time(), state['started_at'], delta=5)


class ErrorReasonTests(unittest.TestCase):
    """Grouping the errors of writes that gave up."""

    def test_urls_and_details_are_left_out(self):
        self.assertEqual('cannot reach <url>', error_reason(
            'cannot reach http://127.0.0.1:9001/produce: [Errno 61] Connection refused'))
        self.assertEqual('not enough replicas', error_reason(
            'not enough replicas: acks=2, but only 1 of 3 replicas are in sync (b1)'))
        self.assertEqual('no in-sync replica is alive', error_reason('no in-sync replica is alive'))


class ChaosRunTests(unittest.TestCase):
    """A short seeded chaos run against a real local cluster (about 20 seconds)."""

    def test_short_chaos_run_passes_every_check(self):
        done = subprocess.run([sys.executable, '-m', 'eventlog', 'chaos', '--duration', '12',
                               '--interval', '2', '--consumers', '2', '--seed', '4'],
                              cwd=ROOT, capture_output=True, text=True, timeout=180)

        self.assertEqual(0, done.returncode, done.stdout[-3000:] + done.stderr)
        self.assertIn('faults planned from seed 4', done.stdout)
        self.assertIn('START', done.stdout)
        self.assertIn('converged', done.stdout)
        self.assertNotIn('FAIL', done.stdout)
        self.assertIn('Every check passed.', done.stdout)


if __name__ == '__main__':
    unittest.main()
