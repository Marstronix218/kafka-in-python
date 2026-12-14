"""Cluster metadata, heartbeat tracking, partition leader routing, and consumer groups.

Kafka references for this module are listed in REFERENCES.md."""

import json
import threading
import time
import uuid
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlparse

from .common import Server, replica_ids


class ISRUpdateRejected(Exception):
    """An /isr request from a broker that is not the current leader, or with a bad ISR."""


class GroupRequestRejected(Exception):
    """A consumer group request the coordinator refuses.

    status is 404 for an unknown member or group and 409 for a fenced request.
    Either way the client should join the group again.
    """

    def __init__(self, message, status=HTTPStatus.CONFLICT):
        super().__init__(message)
        self.status = status


class ControllerState:
    """Thread-safe controller state for a statically assigned broker cluster."""

    def __init__(self, config, heartbeat_timeout=2.0, unclean_leader_election=False,
                 group_session_timeout=3.0):
        if heartbeat_timeout <= 0:
            raise ValueError('heartbeat_timeout must be positive')
        if group_session_timeout <= 0:
            raise ValueError('group_session_timeout must be positive')

        self.config = config
        self.brokers = dict(config.get('brokers', {}))
        self.topics = dict(config.get('topics', {}))
        if not self.brokers:
            raise ValueError('config must contain at least one broker')

        self.heartbeat_timeout = float(heartbeat_timeout)
        self.unclean_leader_election = unclean_leader_election
        self._lock = threading.RLock()
        self._heartbeats = {}
        # Per partition: leader (None until the first election), leader_epoch, isr.
        # In memory only, the project assumes the controller does not fail.
        self._partitions = {}
        # Consumer groups and client stats are in memory too
        self.group_session_timeout = float(group_session_timeout)
        self._groups = {}
        self._stats = {}

    @staticmethod
    def _partition_key(topic, partition):
        return f'{topic}:{partition}'

    def replicas_for(self, topic, partition):
        """Return the replica broker ids of a partition, preferred leader first."""
        topic_config = self.topics.get(topic)
        if topic_config is None:
            known = ', '.join(self.topics)
            raise KeyError(f'unknown topic {topic!r} (known: {known})')

        partitions = int(topic_config['partitions'])
        if partition < 0 or partition >= partitions:
            raise KeyError(f'partition {partition} does not exist; {topic!r} has '
                           f'partitions 0..{partitions - 1}')

        return replica_ids(list(self.brokers), partition, int(topic_config['replication_factor']))

    def heartbeat(self, broker_id):
        """Record that a broker is alive."""
        # Kafka reference: BrokerHeartbeatManager (session timeout, KIP-631)
        if broker_id not in self.brokers:
            raise KeyError(f"unknown broker {broker_id!r} (known: {', '.join(self.brokers)})")

        with self._lock:
            self._heartbeats[broker_id] = time.monotonic()

    def _silent_for(self, broker_id, now):
        """Seconds since a broker's last heartbeat, or None if it never sent one."""
        last_seen = self._heartbeats.get(broker_id)
        return None if last_seen is None else round(now - last_seen, 3)

    def _alive(self, broker_id, now):
        last_seen = self._heartbeats.get(broker_id)
        return last_seen is not None and now - last_seen <= self.heartbeat_timeout

    def _partition_state(self, key, replicas):
        # Epoch -1 means no leader was ever elected, so the first leader gets epoch 0.
        # election records why the current leader was chosen, for the dashboard.
        return self._partitions.setdefault(
            key, {'leader': None, 'leader_epoch': -1, 'isr': list(replicas), 'election': None})

    def route(self, topic, partition):
        """Return the leader, epoch, ISR, replicas and broker URLs of a partition.

        Elects a new leader first if the current one is dead. Returns None when
        no replica can lead.
        """
        replicas = self.replicas_for(topic, partition)
        key = self._partition_key(topic, partition)

        with self._lock:
            now = time.monotonic()
            alive = [broker_id for broker_id in replicas if self._alive(broker_id, now)]
            state = self._partition_state(key, replicas)

            # Keep a live leader so a recovered preferred replica does not preempt it.
            # Otherwise elect the first alive ISR member, so nothing acknowledged is
            # lost. With no ISR member alive the partition stays offline, unless
            # unclean election is on: then any alive replica leads and committed
            # records it lacks are lost.
            # Kafka reference: PartitionChangeBuilder.electLeader
            if state['leader'] not in alive:
                previous, isr_before = state['leader'], list(state['isr'])
                candidates = [broker_id for broker_id in alive if broker_id in state['isr']]
                if candidates:
                    state['leader'] = candidates[0]
                    rule = 'first' if previous is None else 'clean'
                elif alive and self.unclean_leader_election:
                    state['leader'] = alive[0]
                    state['isr'] = [alive[0]]
                    rule = 'unclean'
                else:
                    return None
                state['leader_epoch'] += 1
                state['election'] = {
                    'rule': rule,
                    'previous_leader': previous,
                    'previous_silent_for': self._silent_for(previous, now),
                    'isr_before': isr_before,
                    'alive_replicas': alive,
                    'candidates': candidates,
                    'elected': state['leader'],
                    'leader_epoch': state['leader_epoch'],
                    'heartbeat_timeout': self.heartbeat_timeout,
                    'at': time.time(),
                }

            return {
                'leader': state['leader'],
                'leader_epoch': state['leader_epoch'],
                'isr': list(state['isr']),
                'replicas': replicas,
                'brokers': dict(self.brokers),
                'election': dict(state['election']),
            }

    def unavailable_reason(self, topic, partition):
        """Explain why route() returned None for a partition."""
        replicas = self.replicas_for(topic, partition)
        with self._lock:
            now = time.monotonic()
            if any(self._alive(broker_id, now) for broker_id in replicas):
                return 'no in-sync replica is alive'
        return 'no replica is alive'

    def alter_isr(self, topic, partition, leader, leader_epoch, isr):
        """Replace a partition's ISR on behalf of its leader and return the new state.

        Raises ISRUpdateRejected if the sender is not the current leader at that
        epoch, or if the ISR leaves out the leader or names a non-replica.
        Kafka reference: AlterPartition, sent by Partition.maybeShrinkIsr and
        Partition.maybeExpandIsr.
        """
        replicas = self.replicas_for(topic, partition)
        key = self._partition_key(topic, partition)
        with self._lock:
            # Only the current leader may change the ISR
            state = self._partitions.get(key)
            if state is None or (state['leader'], state['leader_epoch']) != (leader, leader_epoch):
                current = 'none' if state is None else (
                    f"{state['leader']} at epoch {state['leader_epoch']}")
                raise ISRUpdateRejected(f'{leader} at leader epoch {leader_epoch} is not the '
                                        f'current leader of {key} (current: {current})')
            if leader not in isr:
                raise ISRUpdateRejected(f'the ISR must contain the leader {leader}, got {isr}')
            if len(set(isr)) != len(isr) or not set(isr) <= set(replicas):
                raise ISRUpdateRejected(f'the ISR must be distinct replicas of {key} '
                                        f"({', '.join(replicas)}), got {isr}")
            state['isr'] = [broker_id for broker_id in replicas if broker_id in isr]
            return {'leader': leader, 'leader_epoch': leader_epoch, 'isr': list(state['isr'])}

    def metadata(self):
        """Return the topics and broker URLs."""
        return {'topics': self.topics, 'brokers': dict(self.brokers)}

    def health(self):
        """Return the controller status, the brokers that are alive and their heartbeat ages.

        heartbeat_age is the seconds since each broker's last heartbeat (None if it
        never sent one); a broker is dead once its age passes heartbeat_timeout.
        """
        with self._lock:
            now = time.monotonic()
            alive = [broker_id for broker_id in self.brokers if self._alive(broker_id, now)]
            ages = {broker_id: self._silent_for(broker_id, now) for broker_id in self.brokers}
        return {'status': 'ok', 'alive_brokers': alive, 'heartbeat_age': ages,
                'heartbeat_timeout': self.heartbeat_timeout}

    def join_group(self, group, topic, member_id):
        """Add a member to a consumer group, or refresh it, and return its assignment.

        A member that is new to the group bumps the generation and the topic's
        partitions are assigned again. Joining again as an existing member keeps
        the generation but gets a new join_id, which fences the older join.
        Kafka reference: GroupCoordinator JoinGroup and SyncGroup.

        Args:
            group: Name of the consumer group.
            topic: Topic the group consumes. A group is bound to one topic.
            member_id: Id of the joining member.

        Returns:
            dict with group, topic, generation, member_id, join_id, assignment (a
            list of partitions), members and session_timeout.

        Raises:
            KeyError: If the topic is not in the config.
            GroupRequestRejected: If the group already consumes another topic.
        """
        if topic not in self.topics:
            raise KeyError(f"unknown topic {topic!r} (known: {', '.join(self.topics)})")

        with self._lock:
            now = time.monotonic()
            self._expire_members(now)
            state = self._groups.setdefault(group, {'topic': topic, 'generation': 0,
                                                    'members': {}, 'join_ids': {},
                                                    'assignment': {}, 'offsets': {}})
            if state['topic'] != topic:
                raise GroupRequestRejected(f"group {group!r} consumes topic {state['topic']!r}, "
                                           f'not {topic!r}')
            is_new = member_id not in state['members']
            state['members'][member_id] = now
            # A new id on every join, so another process that joined earlier with the
            # same member id is fenced on its next heartbeat or commit
            # Kafka reference: FENCED_INSTANCE_ID for static members
            state['join_ids'][member_id] = uuid.uuid4().hex
            if is_new:
                self._rebalance(state)
            return self._member_view(group, state, member_id)

    def group_heartbeat(self, group, member_id, generation=None, join_id=None):
        """Refresh a member's session and return its current generation and assignment.

        The reply's generation differs from the one the member sent if the group
        rebalanced since; ``rebalance`` is then True.

        Raises:
            GroupRequestRejected: With status 404 if the member is unknown, for
                example because it missed the session timeout, or 409 if join_id
                is from an older join.
        """
        with self._lock:
            now = time.monotonic()
            self._expire_members(now)
            state = self._group_member(group, member_id, join_id)
            state['members'][member_id] = now
            reply = self._member_view(group, state, member_id)
        reply['rebalance'] = generation is not None and generation != reply['generation']
        return reply

    def leave_group(self, group, member_id, join_id=None):
        """Remove a member from a group and rebalance the rest.

        Raises:
            GroupRequestRejected: With status 404 if the member is unknown, or 409
                if join_id is from an older join.
        """
        with self._lock:
            self._expire_members(time.monotonic())
            state = self._group_member(group, member_id, join_id)
            del state['members'][member_id]
            del state['join_ids'][member_id]
            # Rebalance so the remaining members pick up its partitions
            self._rebalance(state)
            return {'group': group, 'generation': state['generation'],
                    'members': sorted(state['members'])}

    def commit_group_offset(self, group, member_id, generation, topic, partition, offset,
                            join_id=None):
        """Store the next offset to read for one partition of a group.

        Only the member that owns the partition at the current generation may
        commit, so a member that missed a rebalance can't overwrite the offsets
        of the new owner. A commit may repeat the stored offset but never go
        below it.
        Kafka reference: OffsetCommit, ILLEGAL_GENERATION and UNKNOWN_MEMBER_ID.

        Args:
            group: Name of the consumer group.
            member_id: Id of the committing member.
            generation: Generation the member got its assignment in.
            topic: Topic of the partition, must be the group's topic.
            partition: Partition the offset is for.
            offset: Next offset to read, one past the last processed record.
            join_id: Id from the member's join. None skips the check.

        Returns:
            dict with group, topic, partition and offset.

        Raises:
            ValueError: If the offset is negative.
            GroupRequestRejected: With status 404 if the member is unknown, or 409
                if the join_id or generation is old, the partition belongs to
                someone else, or the offset is below the stored one.
        """
        if offset < 0:
            raise ValueError(f'offset must not be negative, got {offset}')

        with self._lock:
            now = time.monotonic()
            self._expire_members(now)
            state = self._group_member(group, member_id, join_id)
            if topic != state['topic']:
                raise GroupRequestRejected(f"group {group!r} consumes topic {state['topic']!r}, "
                                           f'not {topic!r}')
            if generation != state['generation']:
                raise GroupRequestRejected(
                    f"generation {generation} of group {group!r} is over (current: "
                    f"{state['generation']}); the group rebalanced, so rejoin it")
            if partition not in state['assignment'][member_id]:
                raise GroupRequestRejected(
                    f'partition {partition} is not assigned to {member_id!r} in generation '
                    f'{generation} of group {group!r}')
            current = state['offsets'].get(partition, 0)
            if offset < current:
                raise GroupRequestRejected(
                    f'cannot commit {offset} for {topic}:{partition}: group {group!r} '
                    f'already committed {current}')

            # A commit also shows the member is alive
            state['members'][member_id] = now
            state['offsets'][partition] = offset
            return {'group': group, 'topic': topic, 'partition': partition, 'offset': offset}

    def group_offsets(self, group):
        """Return the committed offset of every partition a group has committed.

        Raises:
            GroupRequestRejected: With status 404 if the group doesn't exist.
        """
        with self._lock:
            self._expire_members(time.monotonic())
            state = self._groups.get(group)
            if state is None:
                raise GroupRequestRejected(f'unknown group {group!r}', HTTPStatus.NOT_FOUND)
            return {'group': group, 'topic': state['topic'], 'generation': state['generation'],
                    'offsets': self._offsets_view(state)}

    def groups(self):
        """Return every group's topic, generation, members and offsets, and the session timeout."""
        with self._lock:
            now = time.monotonic()
            self._expire_members(now)
            groups = {}
            for name, state in self._groups.items():
                members = [{'member_id': member_id,
                            'assignment': list(state['assignment'].get(member_id, [])),
                            'seconds_since_heartbeat': round(now - last_seen, 3)}
                           for member_id, last_seen in sorted(state['members'].items())]
                groups[name] = {'topic': state['topic'], 'generation': state['generation'],
                                'members': members, 'offsets': self._offsets_view(state)}
            return {'groups': groups, 'session_timeout': self.group_session_timeout}

    def report_stats(self, client_id, kind, topic, counts):
        """Store the latest cumulative per-partition counts of a producer or consumer.

        Args:
            client_id: Id of the reporting client.
            kind: 'producer' or 'consumer'.
            topic: Topic the counts are for.
            counts: Map of partition to records produced or consumed so far.

        Raises:
            KeyError: If the topic is not in the config.
            ValueError: If kind or counts are malformed.
        """
        if kind not in ('producer', 'consumer'):
            raise ValueError(f"kind must be 'producer' or 'consumer', got {kind!r}")
        if topic not in self.topics:
            raise KeyError(f"unknown topic {topic!r} (known: {', '.join(self.topics)})")

        # JSON object keys are strings, so accept "0" as well as 0
        partitions = int(self.topics[topic]['partitions'])
        clean = {}
        for partition, count in counts.items():
            try:
                partition = int(partition)
            except ValueError:
                raise ValueError(f'partition must be an integer, got {partition!r}') from None
            if not 0 <= partition < partitions:
                raise ValueError(f'partition {partition} does not exist; {topic!r} has '
                                 f'partitions 0..{partitions - 1}')
            if type(count) is not int or count < 0:
                raise ValueError(f'count must be a non-negative integer, got {count!r}')
            clean[partition] = count

        with self._lock:
            self._stats[(client_id, kind, topic)] = {'counts': clean, 'reported': time.monotonic()}
        return {'status': 'ok'}

    def stats(self):
        """Return produced and consumed sums per topic and partition, and each client's report."""
        with self._lock:
            now = time.monotonic()
            topics = {}
            clients = []
            for (client_id, kind, topic), entry in sorted(self._stats.items()):
                column = 'produced' if kind == 'producer' else 'consumed'
                for partition, count in entry['counts'].items():
                    sums = topics.setdefault(topic, {}).setdefault(
                        str(partition), {'produced': 0, 'consumed': 0})
                    sums[column] += count
                clients.append({'client_id': client_id, 'kind': kind, 'topic': topic,
                                'counts': {str(p): c for p, c in entry['counts'].items()},
                                'seconds_since_report': round(now - entry['reported'], 3)})
            return {'topics': topics, 'clients': clients}

    def _expire_members(self, now):
        # Drop members that missed the session timeout, then rebalance their groups.
        # Checked lazily on each group request instead of from a timer thread.
        # Kafka reference: GroupCoordinator onExpireHeartbeat (session.timeout.ms)
        for state in self._groups.values():
            expired = [member_id for member_id, last_seen in state['members'].items()
                       if now - last_seen > self.group_session_timeout]
            for member_id in expired:
                del state['members'][member_id]
                del state['join_ids'][member_id]
            if expired:
                self._rebalance(state)

    def _rebalance(self, state):
        # Start a new generation and split the partitions into ranges over the sorted
        # member ids. The first members get one extra partition when the count
        # doesn't divide evenly, and members past the partition count get none.
        # Kafka reference: RangeAssignor
        state['generation'] += 1
        members = sorted(state['members'])
        partitions = int(self.topics[state['topic']]['partitions'])
        state['assignment'] = {}
        start = 0
        for index, member_id in enumerate(members):
            count = partitions // len(members) + (1 if index < partitions % len(members) else 0)
            state['assignment'][member_id] = list(range(start, start + count))
            start += count

    def _group_member(self, group, member_id, join_id=None):
        """Return a group's state, or raise 404 if member_id is not in it.

        Also raises 409 if join_id is given and is not the member's latest one.
        """
        state = self._groups.get(group)
        if state is None or member_id not in state['members']:
            raise GroupRequestRejected(
                f'{member_id!r} is not a member of group {group!r} (it may have missed the '
                f'{self.group_session_timeout:g}s session timeout); join the group again',
                HTTPStatus.NOT_FOUND)
        if join_id is not None and join_id != state['join_ids'][member_id]:
            raise GroupRequestRejected(
                f'{member_id!r} joined group {group!r} again, probably from another process, '
                f'so this older join is fenced; join the group again')
        return state

    def _member_view(self, group, state, member_id):
        """Return what a member needs to know about its group."""
        return {'group': group, 'topic': state['topic'], 'generation': state['generation'],
                'member_id': member_id, 'join_id': state['join_ids'][member_id],
                'assignment': list(state['assignment'][member_id]),
                'members': sorted(state['members']),
                'session_timeout': self.group_session_timeout}

    @staticmethod
    def _offsets_view(state):
        """Return a group's committed offsets with string keys, as JSON has them."""
        return {str(partition): offset for partition, offset in sorted(state['offsets'].items())}


def _error_message(exc):
    # str(KeyError('x')) is "'x'" with quotes, which looks broken in an error message
    if isinstance(exc, KeyError) and exc.args:
        return str(exc.args[0])
    return str(exc)


def _isr_request(body):
    topic, partition = body.get('topic'), body.get('partition')
    leader, leader_epoch, isr = body.get('leader'), body.get('leader_epoch'), body.get('isr')
    if not isinstance(topic, str) or type(partition) is not int:
        raise ValueError('/isr needs a string topic and an integer partition')
    if not isinstance(leader, str) or type(leader_epoch) is not int:
        raise ValueError('/isr needs a string leader and an integer leader_epoch')
    if not isinstance(isr, list) or not all(isinstance(broker_id, str) for broker_id in isr):
        raise ValueError('isr must be a list of broker ids')
    return topic, partition, leader, leader_epoch, isr


def _field(body, name, kind):
    """Return body[name] if it is a non-empty string (kind=str) or an integer (kind=int)."""
    value = body.get(name)
    # type() rather than isinstance, because True and False are ints too
    if type(value) is not kind or value == '':
        expected = 'a non-empty string' if kind is str else 'an integer'
        raise ValueError(f'{name} must be {expected}, got {value!r}')
    return value


def _group_request(state, path, body):
    """Run a POST to /stats or one of the /group/ endpoints and return the reply."""
    if path == '/stats':
        counts = body.get('counts')
        if not isinstance(counts, dict):
            raise ValueError('counts must be an object of partition: count')
        return state.report_stats(_field(body, 'client_id', str), _field(body, 'kind', str),
                                  _field(body, 'topic', str), counts)

    group, member_id = _field(body, 'group', str), _field(body, 'member_id', str)
    if path == '/group/join':
        return state.join_group(group, _field(body, 'topic', str), member_id)
    # Every request after the join carries the join_id, so an older join is fenced
    join_id = _field(body, 'join_id', str)
    if path == '/group/heartbeat':
        return state.group_heartbeat(group, member_id, _field(body, 'generation', int), join_id)
    if path == '/group/leave':
        return state.leave_group(group, member_id, join_id)
    return state.commit_group_offset(group, member_id, _field(body, 'generation', int),
                                     _field(body, 'topic', str), _field(body, 'partition', int),
                                     _field(body, 'offset', int), join_id)


POST_PATHS = ('/heartbeat', '/isr', '/stats', '/group/join', '/group/heartbeat',
              '/group/leave', '/group/commit')


def _handler_for(state):
    class ControllerHandler(BaseHTTPRequestHandler):
        def respond(self, status, payload):
            encoded = json.dumps(payload).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_POST(self):  # noqa: N802 - BaseHTTPRequestHandler API
            path = urlparse(self.path).path
            if path not in POST_PATHS:
                self.respond(HTTPStatus.NOT_FOUND, {'error': f'unknown endpoint POST {path}'})
                return

            # Parse the body and run the request
            try:
                length = int(self.headers.get('Content-Length', '0'))
                body = json.loads(self.rfile.read(length))
                if not isinstance(body, dict):
                    raise ValueError('request body must be an object')
                if path == '/isr':
                    result = state.alter_isr(*_isr_request(body))
                elif path != '/heartbeat':
                    result = _group_request(state, path, body)
                else:
                    if 'broker_id' not in body:
                        raise ValueError('request body needs a broker_id')
                    broker_id = body['broker_id']
                    if not isinstance(broker_id, str):
                        raise ValueError('broker_id must be a string')
                    state.heartbeat(broker_id)
                    result = {'status': 'ok'}
            except ISRUpdateRejected as exc:
                self.respond(HTTPStatus.CONFLICT, {'error': str(exc)})
                return
            except GroupRequestRejected as exc:
                self.respond(exc.status, {'error': str(exc)})
                return
            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                self.respond(HTTPStatus.BAD_REQUEST, {'error': _error_message(exc)})
                return
            self.respond(HTTPStatus.OK, result)

        def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler API
            parsed = urlparse(self.path)
            if parsed.path == '/metadata':
                self.respond(HTTPStatus.OK, state.metadata())
                return
            if parsed.path == '/health':
                self.respond(HTTPStatus.OK, state.health())
                return
            if parsed.path == '/groups':
                self.respond(HTTPStatus.OK, state.groups())
                return
            if parsed.path == '/stats':
                self.respond(HTTPStatus.OK, state.stats())
                return
            if parsed.path == '/group/offsets':
                group = parse_qs(parsed.query).get('group', [''])[0]
                if not group:
                    self.respond(HTTPStatus.BAD_REQUEST,
                                 {'error': '/group/offsets needs a group query parameter'})
                    return
                try:
                    self.respond(HTTPStatus.OK, state.group_offsets(group))
                except GroupRequestRejected as exc:
                    self.respond(exc.status, {'error': str(exc)})
                return
            if parsed.path != '/route':
                self.respond(HTTPStatus.NOT_FOUND, {'error': f'unknown endpoint GET {parsed.path}'})
                return

            # Look up the leader of the partition
            try:
                query = parse_qs(parsed.query)
                if 'topic' not in query or 'partition' not in query:
                    raise ValueError('/route needs topic and partition query parameters')
                topic = query['topic'][0]
                partition = int(query['partition'][0])
                route = state.route(topic, partition)
            except (KeyError, TypeError, ValueError) as exc:
                self.respond(HTTPStatus.BAD_REQUEST, {'error': _error_message(exc)})
                return
            if route is None:
                # NOTE: tests match these exact texts
                self.respond(HTTPStatus.SERVICE_UNAVAILABLE,
                             {'error': state.unavailable_reason(topic, partition)})
                return
            self.respond(HTTPStatus.OK, route)

        def log_message(self, format, *args):
            return

    return ControllerHandler


def run_controller(config, host, port, heartbeat_timeout=2.0, unclean_leader_election=False,
                   group_session_timeout=3.0):
    """Run the controller HTTP server until it is interrupted."""

    state = ControllerState(config, heartbeat_timeout, unclean_leader_election,
                            group_session_timeout)
    server = Server((host, port), _handler_for(state))
    try:
        server.serve_forever()
    finally:
        server.server_close()
