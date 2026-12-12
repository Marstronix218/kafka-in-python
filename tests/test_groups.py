"""Tests for consumer groups: the coordinator in the controller and GroupConsumer."""

import json
import signal
import subprocess
import sys
import threading
import time
import unittest
from http.server import ThreadingHTTPServer

from eventlog.client import ClusterClient, GroupConsumer, Producer
from eventlog.cluster import ROOT, LocalCluster, free_ports
from eventlog.common import APIError
from eventlog.controller import ControllerState, GroupRequestRejected, _handler_for


CONFIG = {
    'brokers': {
        'b1': 'http://127.0.0.1:9101',
        'b2': 'http://127.0.0.1:9102',
        'b3': 'http://127.0.0.1:9103',
    },
    'topics': {'orders': {'partitions': 3, 'replication_factor': 3},
               'audit': {'partitions': 1, 'replication_factor': 3}},
}


class GroupCoordinatorTests(unittest.TestCase):
    """Membership, assignment, expiry and offset commits in ControllerState."""

    def test_range_assignment_over_sorted_member_ids(self):
        state = ControllerState(CONFIG)

        reply = state.join_group('workers', 'orders', 'c')
        self.assertEqual((1, [0, 1, 2]), (reply['generation'], reply['assignment']))

        # Each new member bumps the generation, and ids are sorted before assigning
        reply = state.join_group('workers', 'orders', 'a')
        self.assertEqual((2, [0, 1]), (reply['generation'], reply['assignment']))
        self.assertEqual(['a', 'c'], reply['members'])
        self.assertEqual([2], state.group_heartbeat('workers', 'c')['assignment'])

        state.join_group('workers', 'orders', 'b')
        assignment = {member: state.group_heartbeat('workers', member)['assignment']
                      for member in ('a', 'b', 'c')}
        self.assertEqual({'a': [0], 'b': [1], 'c': [2]}, assignment)

        # Joining again as a member changes nothing
        reply = state.join_group('workers', 'orders', 'a')
        self.assertEqual((3, [0]), (reply['generation'], reply['assignment']))

        # More members than partitions: the last one gets nothing
        reply = state.join_group('workers', 'orders', 'd')
        self.assertEqual((4, []), (reply['generation'], reply['assignment']))

    def test_group_is_bound_to_one_topic(self):
        state = ControllerState(CONFIG)
        state.join_group('workers', 'orders', 'a')

        with self.assertRaises(GroupRequestRejected) as caught:
            state.join_group('workers', 'audit', 'b')
        self.assertEqual(409, caught.exception.status)
        with self.assertRaises(KeyError):
            state.join_group('other', 'missing', 'a')

    def test_leave_rebalances_and_heartbeat_reports_it(self):
        state = ControllerState(CONFIG)
        state.join_group('workers', 'orders', 'a')
        state.join_group('workers', 'orders', 'b')

        reply = state.leave_group('workers', 'b')
        self.assertEqual((3, ['a']), (reply['generation'], reply['members']))

        reply = state.group_heartbeat('workers', 'a', 2)
        self.assertEqual((3, [0, 1, 2], True),
                         (reply['generation'], reply['assignment'], reply['rebalance']))
        self.assertFalse(state.group_heartbeat('workers', 'a', 3)['rebalance'])

        with self.assertRaises(GroupRequestRejected) as caught:
            state.leave_group('workers', 'b')
        self.assertEqual(404, caught.exception.status)

    def test_member_that_misses_the_session_timeout_expires(self):
        state = ControllerState(CONFIG, group_session_timeout=0.2)
        state.join_group('workers', 'orders', 'a')
        state.join_group('workers', 'orders', 'b')

        # Only a keeps sending heartbeats
        time.sleep(0.12)
        state.group_heartbeat('workers', 'a')
        time.sleep(0.12)

        group = state.groups()['groups']['workers']
        self.assertEqual(3, group['generation'])
        self.assertEqual(['a'], [member['member_id'] for member in group['members']])
        self.assertEqual([0, 1, 2], group['members'][0]['assignment'])
        self.assertLess(group['members'][0]['seconds_since_heartbeat'], 0.2)

        with self.assertRaises(GroupRequestRejected) as caught:
            state.group_heartbeat('workers', 'b', 2)
        self.assertEqual(404, caught.exception.status)
        self.assertIn('session timeout', str(caught.exception))

    def test_commit_is_fenced_by_generation_and_assignment(self):
        state = ControllerState(CONFIG)
        state.join_group('workers', 'orders', 'a')
        state.join_group('workers', 'orders', 'b')  # generation 2: a has 0 and 1, b has 2

        self.assertEqual({'group': 'workers', 'topic': 'orders', 'partition': 0, 'offset': 5},
                         state.commit_group_offset('workers', 'a', 2, 'orders', 0, 5))

        # Each of these commits must be refused
        rejected = [('a', 1, 'orders', 0, 6, 409),   # generation is over
                    ('a', 2, 'orders', 2, 6, 409),   # partition belongs to b
                    ('a', 2, 'audit', 0, 6, 409),    # another topic
                    ('a', 2, 'orders', 0, 4, 409),   # behind the committed offset
                    ('z', 2, 'orders', 0, 6, 404)]   # not a member
        for member, generation, topic, partition, offset, status in rejected:
            with self.subTest(member=member, generation=generation, partition=partition):
                with self.assertRaises(GroupRequestRejected) as caught:
                    state.commit_group_offset('workers', member, generation, topic, partition,
                                              offset)
                self.assertEqual(status, caught.exception.status)
        with self.assertRaises(ValueError):
            state.commit_group_offset('workers', 'a', 2, 'orders', 0, -1)

        # Committing the same offset again is fine
        state.commit_group_offset('workers', 'a', 2, 'orders', 0, 5)
        state.commit_group_offset('workers', 'b', 2, 'orders', 2, 9)
        self.assertEqual({'0': 5, '2': 9}, state.group_offsets('workers')['offsets'])

        # Offsets survive a rebalance and the new owner continues from them
        state.leave_group('workers', 'a')
        state.commit_group_offset('workers', 'b', 3, 'orders', 0, 7)
        self.assertEqual({'0': 7, '2': 9}, state.groups()['groups']['workers']['offsets'])

        with self.assertRaises(GroupRequestRejected) as caught:
            state.group_offsets('missing')
        self.assertEqual(404, caught.exception.status)

    def test_joining_again_with_a_member_id_fences_the_older_join(self):
        state = ControllerState(CONFIG)
        old = state.join_group('workers', 'orders', 'a')['join_id']
        new = state.join_group('workers', 'orders', 'a')['join_id']
        self.assertNotEqual(old, new)

        # The same member and generation, but only the newest join is accepted
        calls = [lambda join_id: state.group_heartbeat('workers', 'a', 1, join_id),
                 lambda join_id: state.commit_group_offset('workers', 'a', 1, 'orders', 0, 3,
                                                           join_id),
                 lambda join_id: state.leave_group('workers', 'a', join_id)]
        for call in calls:
            with self.assertRaises(GroupRequestRejected) as caught:
                call(old)
            self.assertEqual(409, caught.exception.status)
        for call in calls:
            call(new)
        self.assertEqual([], state.groups()['groups']['workers']['members'])

    def test_stats_sum_the_latest_report_of_each_client(self):
        state = ControllerState(CONFIG)
        state.report_stats('p1', 'producer', 'orders', {'0': 3, '1': 1})
        state.report_stats('p1', 'producer', 'orders', {'0': 5, '1': 2})  # replaces the first
        state.report_stats('p2', 'producer', 'orders', {'0': 1})
        state.report_stats('c1', 'consumer', 'orders', {0: 4})

        stats = state.stats()
        self.assertEqual({'orders': {'0': {'produced': 6, 'consumed': 4},
                                     '1': {'produced': 2, 'consumed': 0}}}, stats['topics'])
        self.assertEqual(['c1', 'p1', 'p2'], [entry['client_id'] for entry in stats['clients']])
        self.assertEqual({'0': 5, '1': 2}, stats['clients'][1]['counts'])

        bad_reports = [('p1', 'reader', 'orders', {'0': 1}),
                       ('p1', 'producer', 'orders', {'7': 1}),
                       ('p1', 'producer', 'orders', {'x': 1}),
                       ('p1', 'producer', 'orders', {'0': -1})]
        for report in bad_reports:
            with self.subTest(report=report):
                with self.assertRaises(ValueError):
                    state.report_stats(*report)


class GroupHTTPTests(unittest.TestCase):
    """The group and stats endpoints, called through ClusterClient."""

    def setUp(self):
        self.state = ControllerState(CONFIG)
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), _handler_for(self.state))
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.client = ClusterClient(f'http://127.0.0.1:{self.server.server_port}')

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    def assertStatus(self, status, call, *args):
        """Check that call(*args) fails with an APIError of this status."""
        with self.assertRaises(APIError) as caught:
            call(*args)
        self.assertEqual(status, caught.exception.status, str(caught.exception))
        return caught.exception

    def test_group_endpoints(self):
        reply = self.client.join_group('workers', 'orders', 'a')
        a = reply.pop('join_id')
        self.assertEqual({'group': 'workers', 'topic': 'orders', 'generation': 1,
                          'member_id': 'a', 'assignment': [0, 1, 2], 'members': ['a'],
                          'session_timeout': 3.0}, reply)
        b = self.client.join_group('workers', 'orders', 'b')['join_id']

        reply = self.client.group_heartbeat('workers', 'a', 1, a)
        self.assertEqual((2, [0, 1], True),
                         (reply['generation'], reply['assignment'], reply['rebalance']))

        self.client.commit_group_offset('workers', 'a', 2, 'orders', 1, 4, a)
        self.assertEqual({'1': 4}, self.client.group_offsets('workers')['offsets'])

        error = self.assertStatus(409, self.client.commit_group_offset,
                                  'workers', 'a', 1, 'orders', 1, 5, a)
        self.assertIn('rebalanced', str(error))
        self.assertStatus(409, self.client.commit_group_offset,
                          'workers', 'a', 2, 'orders', 2, 5, a)
        self.assertStatus(409, self.client.commit_group_offset,
                          'workers', 'a', 2, 'orders', 1, 5, b)
        self.assertStatus(409, self.client.join_group, 'workers', 'audit', 'c')
        self.assertStatus(404, self.client.group_heartbeat, 'workers', 'z', 2, a)
        self.assertStatus(404, self.client.group_offsets, 'missing')
        self.assertStatus(400, self.client.join_group, 'workers', 'missing', 'c')
        self.assertStatus(400, self.client.group_heartbeat, 'workers', 'a', 'two', a)
        self.assertStatus(400, self.client.group_heartbeat, 'workers', 'a', 2, None)
        self.assertStatus(400, self.client.join_group, '', 'orders', 'c')

        self.client.leave_group('workers', 'b', b)
        reply = self.client.groups()
        groups = reply['groups']
        self.assertEqual(3.0, reply['session_timeout'])
        self.assertEqual(3, groups['workers']['generation'])
        self.assertEqual([0, 1, 2], groups['workers']['members'][0]['assignment'])
        self.assertEqual({'1': 4}, groups['workers']['offsets'])

    def test_idle_member_keeps_its_generation_at_a_short_session_timeout(self):
        # The consumer heartbeats at a third of the timeout the join reply gives it.
        # No broker is up, so every poll is empty.
        self.state.group_session_timeout = 0.6
        consumer = GroupConsumer(self.client, 'workers', 'orders', 'idle')
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            self.assertEqual([], consumer.poll())
            time.sleep(0.05)
        self.assertEqual(1, consumer.generation)
        self.assertEqual(1, self.client.groups()['groups']['workers']['generation'])
        consumer.close()

    def test_newest_process_with_a_member_id_owns_the_commits(self):
        older = GroupConsumer(self.client, 'workers', 'orders', 'shared')
        newer = GroupConsumer(self.client, 'workers', 'orders', 'shared')
        older.join()
        newer.join()

        # The older join is fenced, forgets its assignment and joins again on its next poll
        self.assertFalse(older.commit({0: 1}))
        self.assertIsNone(older.generation)
        self.assertTrue(newer.commit({0: 1}))
        older.poll()
        self.assertFalse(newer.commit({0: 2}))
        self.assertTrue(older.commit({0: 2}))

        group = self.client.groups()['groups']['workers']
        self.assertEqual((1, ['shared'], {'0': 2}),
                         (group['generation'], [m['member_id'] for m in group['members']],
                          group['offsets']))
        older.close()
        newer.close()
        self.assertEqual([], self.client.groups()['groups']['workers']['members'])

    def test_cli_group_consume_errors(self):
        base = [sys.executable, '-m', 'eventlog', 'consume', '--topic', 'orders', '--group', 'g']

        # Flags of the single-partition consumer don't mix with --group
        done = subprocess.run(base + ['--controller', self.client.controller_url,
                                      '--partition', '0', '--commit'],
                              cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(1, done.returncode)
        self.assertIn("--group can't be used with --partition, --commit", done.stderr)

        # A single poll against a controller that isn't there fails instead of
        # printing nothing
        port, = free_ports(1)
        done = subprocess.run(base + ['--controller', f'http://127.0.0.1:{port}'],
                              cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(1, done.returncode)
        self.assertIn('cannot reach', done.stderr)

    def test_stats_endpoints(self):
        self.client.report_stats('p1', 'producer', 'orders', {0: 2, 2: 1})
        self.client.report_stats('c1', 'consumer', 'orders', {0: 2})

        stats = self.client.stats()
        self.assertEqual({'0': {'produced': 2, 'consumed': 2},
                          '2': {'produced': 1, 'consumed': 0}}, stats['topics']['orders'])
        self.assertEqual(2, len(stats['clients']))
        self.assertStatus(400, self.client.report_stats, 'p1', 'producer', 'missing', {0: 1})
        self.assertStatus(400, self.client.report_stats, 'p1', 'other', 'orders', {0: 1})


class GroupConsumerClusterTests(unittest.TestCase):
    """GroupConsumer against a real local cluster."""

    TOPIC = 'events'

    def setUp(self):
        self.cluster = LocalCluster(group_session_timeout=2.0)
        self.cluster.start()
        self.addCleanup(self.cluster.stop)
        self.client = self.cluster.client
        self.producer = Producer(self.client, report_stats=True)
        self.produced = {}

    def produce(self, count):
        """Write count records spread over the three partitions."""
        start = len(self.produced)
        for index in range(start, start + count):
            reply = self.producer.produce(self.TOPIC, f'value-{index}', partition=index % 3)
            self.produced[(reply['partition'], reply['offset'])] = f'value-{index}'

    def poll_until(self, consumers, seen, condition, timeout=15.0):
        """Poll and commit with every consumer until condition() is true."""
        deadline = time.monotonic() + timeout
        while not condition():
            if time.monotonic() > deadline:
                self.fail(f'timed out; seen {len(seen)} of {len(self.produced)} records')
            for consumer in consumers:
                records = consumer.poll()
                for record in records:
                    seen.setdefault((record['partition'], record['offset']), []).append(
                        (consumer.member_id, record['value']))
                consumer.commit(records)
            time.sleep(0.05)

    def test_members_share_partitions_and_survivor_takes_over(self):
        self.produce(30)
        first = GroupConsumer(self.client, 'workers', self.TOPIC, 'member-a', report_stats=True)
        second = GroupConsumer(self.client, 'workers', self.TOPIC, 'member-b', report_stats=True)
        first.join()
        second.join()
        first.heartbeat()
        self.assertEqual(([0, 1], [2]), (first.assignment, second.assignment))
        self.assertEqual(first.generation, second.generation)

        # Each member reads only its own partitions
        seen = {}
        self.poll_until([first, second], seen, lambda: len(seen) == len(self.produced))
        readers = {partition: {member for member, _ in readings}
                   for (partition, _), readings in seen.items()}
        self.assertEqual({0: {'member-a'}, 1: {'member-a'}, 2: {'member-b'}}, readers)

        # The second member reads new records but dies before committing them
        self.produce(30)
        uncommitted = [(record['partition'], record['offset']) for record in second.poll()]
        self.assertTrue(uncommitted)
        self.assertTrue(all(partition == 2 for partition, _ in uncommitted))

        # The first member takes over partition 2 after the session timeout and gets
        # the records the second one never committed
        seen_after = {}
        self.poll_until([first], seen_after,
                        lambda: set(seen) | set(seen_after) == set(self.produced))
        self.assertEqual([0, 1, 2], first.assignment)
        self.assertTrue(set(uncommitted) <= set(seen_after))
        for key, readings in {**seen, **seen_after}.items():
            self.assertEqual(self.produced[key], readings[0][1])

        # Every record is committed, and the dead member is gone from the group
        group = self.client.groups()['groups']['workers']
        self.assertEqual(['member-a'], [member['member_id'] for member in group['members']])
        ends = {str(partition): sum(1 for p, _ in self.produced if p == partition)
                for partition in range(3)}
        self.assertEqual(ends, group['offsets'])

        # A commit from the dead member's generation is fenced and makes it rejoin
        self.assertFalse(second.commit({2: ends['2']}))
        self.assertIsNone(second.generation)

        # It rejoins, then the first member leaves and it takes over everything
        second.poll()
        first.heartbeat()
        self.assertEqual(([0, 1], [2]), (first.assignment, second.assignment))
        first.close()
        second.heartbeat()
        self.assertEqual([0, 1, 2], second.assignment)
        self.assertEqual([], second.poll())
        second.close()
        self.assertEqual([], self.client.groups()['groups']['workers']['members'])

        # Produced counts each record once, consumed counts every delivery
        self.producer.flush_stats()
        stats = self.client.stats()['topics'][self.TOPIC]
        self.assertEqual(60, sum(entry['produced'] for entry in stats.values()))
        self.assertGreaterEqual(sum(entry['consumed'] for entry in stats.values()),
                                60 + len(uncommitted))

    def test_poll_keeps_going_through_a_leader_failover(self):
        self.produce(15)
        consumer = GroupConsumer(self.client, 'failover', self.TOPIC)
        consumer.join()

        # Polls skip partition 0 until the controller elects a new leader for it
        self.cluster.kill_broker(self.cluster.leader(self.TOPIC, 0))
        seen = {}
        self.poll_until([consumer], seen, lambda: set(seen) == set(self.produced))
        consumer.close()
        offsets = self.client.group_offsets('failover')['offsets']
        self.assertEqual({'0': 5, '1': 5, '2': 5}, offsets)

    def test_cli_group_consume_and_groups_command(self):
        self.produce(12)
        base = [sys.executable, '-m', 'eventlog']
        controller = ['--controller', self.cluster.controller_url]

        # One poll without --follow prints every record and commits them
        done = subprocess.run(base + ['consume', *controller, '--topic', self.TOPIC,
                                      '--group', 'cli'],
                              cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(0, done.returncode, done.stderr)
        printed = [json.loads(line) for line in done.stdout.splitlines()]
        self.assertEqual(set(self.produced),
                         {(record['partition'], record['offset']) for record in printed})

        # --follow keeps going until SIGTERM, then leaves the group
        self.produce(6)
        process = subprocess.Popen(base + ['consume', *controller, '--topic', self.TOPIC,
                                           '--group', 'cli', '--member-id', 'follower',
                                           '--follow'],
                                   cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   text=True)
        try:
            deadline = time.monotonic() + 15
            while self.client.groups()['groups']['cli']['offsets'] != \
                    {'0': 6, '1': 6, '2': 6}:
                self.assertLess(time.monotonic(), deadline, 'follower never committed')
                time.sleep(0.1)
            process.send_signal(signal.SIGTERM)
            out, err = process.communicate(timeout=10)
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()
        self.assertEqual(0, process.returncode, err)
        self.assertEqual(6, len(out.splitlines()))
        self.assertEqual([], self.client.groups()['groups']['cli']['members'])

        done = subprocess.run(base + ['groups', *controller], cwd=ROOT, capture_output=True,
                              text=True, timeout=30)
        self.assertEqual(0, done.returncode, done.stderr)
        self.assertIn('group cli   topic events', done.stdout)
        self.assertIn('committed offsets: 0=6 1=6 2=6', done.stdout)


if __name__ == '__main__':
    unittest.main()
