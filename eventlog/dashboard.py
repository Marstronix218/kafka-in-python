"""A small web dashboard: cluster status, consumer groups, produce, read records, fault rules,
and the timeline of a chaos test.

The browser only talks to this server, which reaches the controller and brokers
with the same ClusterClient the CLI uses. That keeps the brokers free of CORS
headers and lets the page work when only the dashboard port is exposed.
"""

import json
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from .client import ClusterClient, Producer
from .common import DEFAULT_ACKS, APIError, Server


PAGE = Path(__file__).with_name('dashboard.html')
MAX_BODY_BYTES = 1 << 20
MAX_PRODUCE_COUNT = 1000
# Shown when the controller can't be asked; the CLI default
GROUP_SESSION_SECONDS = 3.0


class Dashboard:
    """The actions behind the dashboard's JSON endpoints."""

    def __init__(self, controller_url, group_session_timeout=GROUP_SESSION_SECONDS,
                 chaos_file=None):
        self.client = ClusterClient(controller_url)
        self.group_session_timeout = group_session_timeout
        # chaos.json of a chaos test that started this dashboard, if any
        self.chaos_file = None if chaos_file is None else Path(chaos_file)
        # One idempotent producer for the whole dashboard, so a retried write
        # from the page is never stored twice. It reports stats, so records sent
        # from the page count as produced.
        self.producer = Producer(self.client, report_stats=True)

    def status(self):
        """Return the cluster status with consumer groups, client stats and pipeline counts.

        A part that can't be fetched is left empty and the reason goes in
        ``errors``, so the page shows the controller as down instead of failing.
        Unreachable brokers already show as None in cluster_status.
        """
        errors = {}
        session_timeout = self.group_session_timeout
        try:
            status = self.client.cluster_status()
        except APIError as exc:
            errors['controller'] = str(exc)
            status = {'brokers': {}, 'alive_brokers': [], 'partitions': [], 'faults': {},
                      'heartbeat_age': {}, 'heartbeat_timeout': None}
        try:
            reply = self.client.groups()
            groups = reply['groups']
            session_timeout = reply.get('session_timeout', session_timeout)
        except APIError as exc:
            errors['groups'] = str(exc)
            groups = {}
        try:
            stats = self.client.stats()
        except APIError as exc:
            errors['stats'] = str(exc)
            stats = {'topics': {}, 'clients': []}

        status.update(controller_up='controller' not in errors, errors=errors,
                      groups=groups, stats=stats,
                      pipeline=pipeline(status['partitions'], groups, stats),
                      group_session_timeout=session_timeout, chaos=self.chaos(),
                      controller_url=self.client.controller_url)
        return status

    def chaos(self):
        """Return the chaos test's state from its chaos.json, with the time now.

        None without a chaos file, or before the test has written it.
        """
        if self.chaos_file is None:
            return None
        try:
            state = json.loads(self.chaos_file.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            return None
        state['now'] = time.time()
        return state

    def records(self, topic, partition, offset, limit):
        return self.client.fetch(topic, partition, offset, limit)

    def produce(self, body):
        topic = body.get('topic')
        if not isinstance(topic, str) or not topic:
            raise ValueError('topic is required')
        text = body.get('value')
        if not isinstance(text, str) or not text.strip():
            raise ValueError('value is required')
        try:
            value = json.loads(text)
        except json.JSONDecodeError:
            raise ValueError(f'value is not valid JSON (strings need quotes): {text!r}') from None
        key = body.get('key') or None
        partition = body.get('partition')
        if partition in ('', None):
            partition = None
        elif type(partition) is not int:
            raise ValueError(f'partition must be an integer, got {partition!r}')
        acks = body.get('acks', DEFAULT_ACKS)
        count = body.get('count', 1)
        if type(acks) is not int or type(count) is not int:
            raise ValueError('acks and count must be integers')
        if not 1 <= count <= MAX_PRODUCE_COUNT:
            raise ValueError(f'count must be 1..{MAX_PRODUCE_COUNT}, got {count}')
        try:
            acked = [self.producer.produce(topic, value, key=key, partition=partition, acks=acks)
                     for _ in range(count)]
        finally:
            # Stats go out at most once a second, so send the last ones now
            self.producer.flush_stats()
        return {'acked': acked}

    def set_faults(self, body):
        broker_id, rules = body.get('broker'), body.get('rules')
        if not isinstance(broker_id, str) or not isinstance(rules, list):
            raise ValueError('needs a broker id and a list of rules')
        return self.client.set_faults(broker_id, rules)


def pipeline(partitions, groups, stats):
    """Count where the records of each partition are, from producer to consumer group.

    The stages are produced (records producers sent, as they report it), logged
    (the leader's log end), committed (the high watermark) and consumed (each
    group's committed offset). Without a leader, logged and committed come from
    the furthest replica that answered. polled is what consumers reported
    reading, redeliveries included, so it can be above produced.

    Args:
        partitions: The partitions list from ClusterClient.cluster_status.
        groups: The groups dict from ClusterClient.groups.
        stats: The reply of ClusterClient.stats.

    Returns:
        dict of topic to {'partitions': [row, ...], 'total': row}. A count is None
        when nothing reports it, for example produced with no reporting producer.
    """
    reporting = {(client['kind'], client['topic']) for client in stats['clients']}
    topics = {}
    for entry in partitions:
        topic, partition = entry['topic'], entry['partition']
        logs = entry['replicas']
        if logs.get(entry['leader']):
            logs = [logs[entry['leader']]]
        else:
            logs = [log for log in logs.values() if log]
        counts = stats['topics'].get(topic, {}).get(str(partition), {})

        row = {'partition': partition,
               'produced': counts.get('produced', 0) if ('producer', topic) in reporting
               else None,
               'logged': max((log['last_offset'] + 1 for log in logs), default=None),
               'committed': max((log['committed_offset'] + 1 for log in logs), default=None),
               'consumed': {name: group['offsets'].get(str(partition), 0)
                            for name, group in groups.items() if group['topic'] == topic},
               'polled': counts.get('consumed', 0) if ('consumer', topic) in reporting
               else None}
        row['lag'] = _lag(row)
        topics.setdefault(topic, {'partitions': []})['partitions'].append(row)

    for view in topics.values():
        view['total'] = _total(view['partitions'])
    return topics


def _lag(row):
    """Return the gaps between the pipeline stages of one row."""
    def gap(upper, lower):
        if upper is None or lower is None:
            return None
        return max(0, upper - lower)

    return {'not_logged': gap(row['produced'], row['logged']),
            'uncommitted': gap(row['logged'], row['committed']),
            'consumer': {name: gap(row['committed'], offset)
                         for name, offset in row['consumed'].items()}}


def _total(rows):
    """Add up the partition rows of a topic. Lags are summed per partition."""
    def add(values):
        values = [value for value in values if value is not None]
        return sum(values) if values else None

    names = rows[0]['consumed'] if rows else {}
    total = {name: add(row[name] for row in rows)
             for name in ('produced', 'logged', 'committed', 'polled')}
    total['consumed'] = {name: add(row['consumed'][name] for row in rows) for name in names}
    total['lag'] = {
        'not_logged': add(row['lag']['not_logged'] for row in rows),
        'uncommitted': add(row['lag']['uncommitted'] for row in rows),
        'consumer': {name: add(row['lag']['consumer'][name] for row in rows) for name in names}}
    return total


def _handler_for(dashboard):
    class DashboardHandler(BaseHTTPRequestHandler):

        def log_message(self, format, *args):
            pass

        def send(self, code, payload, content_type):
            self.send_response(code)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(payload)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(payload)

        def reply(self, action):
            try:
                code, data = HTTPStatus.OK, action()
            except APIError as exc:
                code, data = exc.status, {'error': str(exc), **exc.fields}
            except (ValueError, KeyError, TypeError) as exc:
                code, data = HTTPStatus.BAD_REQUEST, {'error': str(exc)}
            except Exception as exc:
                # Anything else is a bug, but the page still gets an answer
                code, data = HTTPStatus.INTERNAL_SERVER_ERROR, {
                    'error': f'{type(exc).__name__}: {exc}'}
            self.send(code, json.dumps(data).encode(), 'application/json')

        def records(self, query):
            if 'topic' not in query or 'partition' not in query:
                raise ValueError('/api/records needs topic and partition query parameters')
            return dashboard.records(query['topic'], int(query['partition']),
                                     int(query.get('offset', 0)), int(query.get('limit', 50)))

        def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler API
            parsed = urlparse(self.path)
            query = {name: values[0] for name, values in parse_qs(parsed.query).items()}
            if parsed.path in ('/', '/index.html'):
                self.send(HTTPStatus.OK, PAGE.read_bytes(), 'text/html; charset=utf-8')
            elif parsed.path == '/api/status':
                self.reply(dashboard.status)
            elif parsed.path == '/api/records':
                self.reply(lambda: self.records(query))
            else:
                self.send(HTTPStatus.NOT_FOUND, json.dumps(
                    {'error': f'unknown endpoint GET {parsed.path}'}).encode(), 'application/json')

        def do_POST(self):  # noqa: N802 - BaseHTTPRequestHandler API
            routes = {'/api/produce': dashboard.produce, '/api/faults': dashboard.set_faults}

            def action():
                handler = routes.get(self.path)
                if handler is None:
                    raise APIError(HTTPStatus.NOT_FOUND, f'unknown endpoint POST {self.path}')
                # A form on another site can't send this type without a CORS preflight,
                # which this server never answers, so it can't change the cluster
                if self.headers.get_content_type() != 'application/json':
                    raise APIError(HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
                                   'POST needs Content-Type: application/json')
                size = int(self.headers.get('Content-Length', '0'))
                if not 0 <= size <= MAX_BODY_BYTES:
                    raise ValueError(f'request body must be 0..{MAX_BODY_BYTES} bytes')
                body = json.loads(self.rfile.read(size) or b'{}')
                if not isinstance(body, dict):
                    raise ValueError('request body must be a JSON object')
                return handler(body)

            self.reply(action)

    return DashboardHandler


def make_server(controller_url, host, port, group_session_timeout=GROUP_SESSION_SECONDS,
                chaos_file=None):
    """Return a dashboard HTTP server bound to host:port, not yet serving."""
    dashboard = Dashboard(controller_url, group_session_timeout, chaos_file)
    server = Server((host, port), _handler_for(dashboard))
    server.daemon_threads = True
    return server


def run_dashboard(controller_url, host, port, chaos_file=None):
    """Serve the dashboard until interrupted."""
    server = make_server(controller_url, host, port, chaos_file=chaos_file)
    print(f'dashboard on http://{host}:{server.server_port} (controller {controller_url})',
          flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
