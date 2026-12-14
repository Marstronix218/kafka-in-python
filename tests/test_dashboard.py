"""Tests for the web dashboard against a real local cluster."""

import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from eventlog.client import GroupConsumer, Producer
from eventlog.common import APIError
from eventlog.cluster import LocalCluster, wait_until
from eventlog.dashboard import Dashboard, make_server, pipeline


class PipelineTests(unittest.TestCase):
    """The pipeline counts, from made-up status, groups and stats."""

    def test_counts_and_lags_per_partition_and_topic(self):
        partitions = [
            {'topic': 'events', 'partition': 0, 'leader': 'b1', 'leader_epoch': 0, 'isr': ['b1'],
             'replicas': {'b1': {'last_offset': 9, 'committed_offset': 7},
                          'b2': {'last_offset': 12, 'committed_offset': 3}}},
            # No leader: the furthest replica that answered is used
            {'topic': 'events', 'partition': 1, 'leader': None, 'leader_epoch': None, 'isr': [],
             'replicas': {'b1': None, 'b2': {'last_offset': 4, 'committed_offset': 4}}},
        ]
        groups = {'workers': {'topic': 'events', 'generation': 2, 'members': [],
                              'offsets': {'0': 5}},
                  'other': {'topic': 'audit', 'generation': 1, 'members': [], 'offsets': {}}}
        stats = {'topics': {'events': {'0': {'produced': 12, 'consumed': 6},
                                       '1': {'produced': 5, 'consumed': 0}}},
                 'clients': [{'client_id': 'p', 'kind': 'producer', 'topic': 'events'},
                             {'client_id': 'c', 'kind': 'consumer', 'topic': 'events'}]}

        view = pipeline(partitions, groups, stats)['events']
        first, second = view['partitions']
        self.assertEqual((12, 10, 8, {'workers': 5}, 6),
                         (first['produced'], first['logged'], first['committed'],
                          first['consumed'], first['polled']))
        self.assertEqual({'not_logged': 2, 'uncommitted': 2, 'consumer': {'workers': 3}},
                         first['lag'])
        self.assertEqual((5, 5, {'workers': 0}), (second['logged'], second['committed'],
                                                  second['consumed']))
        self.assertEqual((17, 15, 13, {'workers': 5}),
                         (view['total']['produced'], view['total']['logged'],
                          view['total']['committed'], view['total']['consumed']))
        self.assertEqual({'not_logged': 2, 'uncommitted': 2, 'consumer': {'workers': 8}},
                         view['total']['lag'])

    def test_counts_without_reports_are_none(self):
        partitions = [{'topic': 'events', 'partition': 0, 'leader': None, 'leader_epoch': None,
                       'isr': [], 'replicas': {'b1': None}}]
        row = pipeline(partitions, {}, {'topics': {}, 'clients': []})['events']['partitions'][0]
        self.assertEqual((None, None, None, None),
                         (row['produced'], row['logged'], row['committed'], row['polled']))
        self.assertEqual({'not_logged': None, 'uncommitted': None, 'consumer': {}}, row['lag'])


class ChaosFileTests(unittest.TestCase):
    """The chaos test's state, read from its chaos.json."""

    def test_chaos_state_is_read_when_there_is_a_file(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        path = Path(temporary.name) / 'chaos.json'

        self.assertIsNone(Dashboard('http://127.0.0.1:1').chaos())
        dashboard = Dashboard('http://127.0.0.1:1', chaos_file=path)
        self.assertIsNone(dashboard.chaos())
        path.write_text(json.dumps({'phase': 'chaos', 'events': []}))
        state = dashboard.chaos()
        self.assertEqual('chaos', state['phase'])
        self.assertAlmostEqual(time.time(), state['now'], delta=5)


class DashboardClusterTests(unittest.TestCase):
    """The dashboard's HTTP endpoints with a producer and a consumer group running."""

    TOPIC = 'events'

    def setUp(self):
        self.cluster = LocalCluster(group_session_timeout=4.0)
        self.cluster.start()
        self.addCleanup(self.cluster.stop)

        # Port 0 lets the OS pick a free port
        self.server = make_server(self.cluster.controller_url, '127.0.0.1', 0)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = f'http://127.0.0.1:{self.server.server_port}'

    def get(self, path):
        with urlopen(self.url + path, timeout=10) as response:
            return response.status, response.headers['Content-Type'], response.read()

    def status(self):
        code, _, body = self.get('/api/status')
        self.assertEqual(200, code)
        return json.loads(body)

    def test_page_is_served(self):
        code, content_type, body = self.get('/')
        self.assertEqual(200, code)
        self.assertTrue(content_type.startswith('text/html'))
        self.assertIn(b'Pipeline', body)
        self.assertIn(b'Consumer groups', body)

    def test_pipeline_groups_and_lag(self):
        client = self.cluster.client
        producer = Producer(client, report_stats=True)
        for index in range(15):
            producer.produce(self.TOPIC, {'n': index}, partition=index % 3)
        producer.flush_stats()

        # Consume and commit everything, then keep polling until the consumed
        # counts reach the controller
        consumer = GroupConsumer(client, 'workers', self.TOPIC, 'member-a', report_stats=True)
        self.addCleanup(consumer.close)
        seen = []

        def caught_up():
            records = consumer.poll()
            seen.extend(records)
            consumer.commit(records)
            total = self.status()['pipeline'][self.TOPIC]['total']
            return total['polled'] == 15 and total['consumed'] == {'workers': 15} and total

        total = wait_until(caught_up, 15, 'the dashboard to show 15 consumed records')
        self.assertEqual(15, len(seen))
        self.assertEqual((15, 15, 15), (total['produced'], total['logged'], total['committed']))
        self.assertEqual({'not_logged': 0, 'uncommitted': 0, 'consumer': {'workers': 0}},
                         total['lag'])

        status = self.status()
        self.assertTrue(status['controller_up'])
        self.assertEqual({}, status['errors'])
        self.assertEqual(4.0, status['group_session_timeout'])
        self.assertEqual(self.cluster.controller_url, status['controller_url'])
        group = status['groups']['workers']
        self.assertEqual(self.TOPIC, group['topic'])
        self.assertEqual(['member-a'], [member['member_id'] for member in group['members']])
        self.assertEqual([0, 1, 2], group['members'][0]['assignment'])
        self.assertEqual({'0': 5, '1': 5, '2': 5}, group['offsets'])
        kinds = {client['kind'] for client in status['stats']['clients']}
        self.assertEqual({'producer', 'consumer'}, kinds)

        # Three more records on partition 2 that the group hasn't read yet
        for index in range(3):
            producer.produce(self.TOPIC, {'late': index}, partition=2)
        producer.flush_stats()

        def lagging():
            row = self.status()['pipeline'][self.TOPIC]['partitions'][2]
            return row['committed'] == 8 and row
        row = wait_until(lagging, 10, 'partition 2 to commit the new records')
        self.assertEqual((8, 8, 8, {'workers': 5}),
                         (row['produced'], row['logged'], row['committed'], row['consumed']))
        self.assertEqual({'not_logged': 0, 'uncommitted': 0, 'consumer': {'workers': 3}},
                         row['lag'])

    def test_rejected_records_are_not_counted_as_produced(self):
        producer = Producer(self.cluster.client, report_stats=True)
        producer.produce(self.TOPIC, {'n': 1}, partition=1)
        # acks=0 is refused with a 400 before anything is stored
        with self.assertRaises(APIError) as caught:
            producer.produce(self.TOPIC, {'n': 2}, partition=1, acks=0)
        self.assertEqual(400, caught.exception.status)
        # So is a partition that does not exist, and it must not stop later reports
        with self.assertRaises(APIError) as caught:
            producer.produce(self.TOPIC, {'n': 3}, partition=99)
        self.assertEqual(400, caught.exception.status)
        producer.produce(self.TOPIC, {'n': 4}, partition=1)
        producer.produce(self.TOPIC, {'n': 5}, partition=2)
        producer.flush_stats()

        rows = self.status()['pipeline'][self.TOPIC]['partitions']
        self.assertEqual((2, 2), (rows[1]['produced'], rows[1]['logged']))
        self.assertEqual((1, 1), (rows[2]['produced'], rows[2]['logged']))
        self.assertEqual(0, rows[1]['lag']['not_logged'])

    def test_status_is_served_with_a_broker_down(self):
        victim = 'b3'
        self.cluster.kill_broker(victim)

        def shown_down():
            status = self.status()
            return victim not in status['alive_brokers'] and status
        status = wait_until(shown_down, 10, f'{victim} to show as down')

        self.assertTrue(status['controller_up'])
        self.assertIsNone(status['faults'][victim])
        for entry in status['partitions']:
            self.assertIsNone(entry['replicas'][victim])

        # The other replicas still give the pipeline its log counts
        view = status['pipeline'][self.TOPIC]
        self.assertEqual(3, len(view['partitions']))
        self.assertTrue(all(row['logged'] == 0 for row in view['partitions']))

        # Producing through the dashboard still works on two brokers
        wait_until(lambda: victim not in self.cluster.client.route(self.TOPIC, 0)['isr'], 10,
                   f'{victim} to leave the ISR')
        self.assertEqual(1, self.produce_through_dashboard())

    def test_status_is_served_with_the_controller_down(self):
        controller = self.cluster.processes['controller']
        controller.kill()
        controller.wait(timeout=5)

        status = self.status()
        self.assertFalse(status['controller_up'])
        self.assertIn('controller', status['errors'])
        self.assertEqual(({}, {}, []), (status['groups'], status['pipeline'],
                                        status['partitions']))

    def test_bad_requests_get_clear_errors(self):
        with self.assertRaises(HTTPError) as caught:
            self.get('/api/records?partition=0')
        self.assertEqual(400, caught.exception.code)
        self.assertIn('needs topic and partition', json.loads(caught.exception.read())['error'])

        # A POST that a plain cross-site form could send is refused
        request = Request(self.url + '/api/faults', method='POST',
                          data=json.dumps({'broker': 'b1', 'rules': []}).encode(),
                          headers={'Content-Type': 'text/plain'})
        with self.assertRaises(HTTPError) as caught:
            urlopen(request, timeout=10)
        self.assertEqual(415, caught.exception.code)

    def produce_through_dashboard(self):
        """Send one record with POST /api/produce and return how many were acked."""
        body = json.dumps({'topic': self.TOPIC, 'value': '{"n": 1}', 'partition': 0,
                           'acks': 2}).encode()
        request = Request(self.url + '/api/produce', data=body, method='POST',
                          headers={'Content-Type': 'application/json'})
        deadline = time.monotonic() + 10
        while True:
            try:
                with urlopen(request, timeout=10) as response:
                    return len(json.loads(response.read())['acked'])
            except OSError:
                # The new ISR may not be in place yet
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)


if __name__ == '__main__':
    unittest.main()
