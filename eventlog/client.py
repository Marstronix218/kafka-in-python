"""Client side of the event log: cluster client, idempotent producer and consumers.

Kafka references for this module are listed in REFERENCES.md."""

import json
import os
import threading
import time
import uuid
from http import HTTPStatus
from pathlib import Path
from urllib.parse import urlencode

from .common import (DEFAULT_ACKS, NOT_LEADER, UNAVAILABLE, APIError,
                     partition_for_key, replica_ids, request_json)


PRODUCE_TIMEOUT_SECONDS = 3.0
FETCH_ATTEMPTS = 3
STATUS_TIMEOUT_SECONDS = 0.5
# A group member heartbeats this many times per session timeout
GROUP_HEARTBEATS_PER_SESSION = 3
STATS_REPORT_SECONDS = 1.0
# The coordinator answers 404 for a member it dropped and 409 for a fenced request
GROUP_REJOIN_STATUSES = (HTTPStatus.NOT_FOUND, HTTPStatus.CONFLICT)


class ClusterClient:
    """Find partition leaders through the controller and send requests to them.

    Kafka reference: Metadata.currentLeader (Java client), kafka-python
    ClusterMetadata.leader_for_partition, confluent-kafka-python PartitionMetadata.
    """

    def __init__(self, controller_url):
        self.controller_url = controller_url.rstrip('/')
        self._lock = threading.Lock()
        self._producer = None

    def metadata(self):
        """Return the cluster layout from the controller."""
        return request_json(self.controller_url + '/metadata')

    def route(self, topic, partition):
        """Return the leader, replicas and ISR of one partition."""
        query = urlencode({'topic': topic, 'partition': partition})
        return request_json(self.controller_url + '/route?' + query)

    def produce(self, topic, value, key=None,
                partition=None, acks=DEFAULT_ACKS, retries=3,
                producer_id=None, sequence=None):
        """Write one record and return the leader's reply.

        Without producer_id the record goes through this client's own Producer.
        With producer_id, exactly that id and sequence are sent, and every retry
        resends the same pair, so a retry after a lost reply gets the stored offset
        back with duplicate=true.

        :param producer_id: id to write under, needs a sequence
        :param sequence: sequence number of this record
        :return: dict with topic, partition, offset, acks, producer_id, sequence, duplicate
        :raises APIError: when the last attempt fails
        """
        # Without an id, use this client's own idempotent Producer
        if producer_id is None:
            if sequence is not None:
                raise ValueError('a sequence needs a producer_id')
            with self._lock:
                if self._producer is None:
                    self._producer = Producer(self)
            return self._producer.produce(topic, value, key, partition, acks, retries)
        if sequence is None:
            raise ValueError('a producer_id needs a sequence')

        # Pick the partition and build the request
        if partition is None:
            partition = partition_for_key(key, self._partition_count(topic), value)
        body = {'topic': topic, 'partition': partition, 'key': key, 'value': value, 'acks': acks,
                'producer_id': producer_id, 'sequence': sequence}

        # Send it, retrying the errors that can clear on their own
        last_error = None
        for attempt in range(retries + 1):
            try:
                url = self._leader_url(topic, partition) + '/produce'
                return request_json(url, 'POST', body, timeout=PRODUCE_TIMEOUT_SECONDS)
            except APIError as exc:
                last_error = exc
                # A new leader gets promoted or a follower comes back, anything else is
                # the caller's problem
                # Kafka reference: Sender retries retriable errors after Metadata.requestUpdate
                if exc.status not in (NOT_LEADER, UNAVAILABLE) or attempt == retries:
                    raise
                time.sleep(min(0.2 * (attempt + 1), 0.8))
        raise last_error or RuntimeError('produce failed')

    def fetch(self, topic, partition, offset=0, limit=100):
        """Read records from a partition's leader, starting at offset."""
        query = urlencode({'topic': topic, 'partition': partition,
                           'offset': offset, 'limit': limit})
        last_error = None
        for _ in range(FETCH_ATTEMPTS):
            try:
                return request_json(self._leader_url(topic, partition) + '/fetch?' + query)
            except APIError as exc:
                last_error = exc
                # Retry only if leadership moved between the controller and the broker
                # A 503 here means there is no reachable replica to read from
                if exc.status != NOT_LEADER:
                    raise
        raise last_error or RuntimeError('fetch failed')

    def faults(self, broker_id):
        """Return a broker's fault rules."""
        return request_json(self._broker_url(broker_id) + '/faults')

    def set_faults(self, broker_id, rules, seed=None):
        """Replace a broker's fault rules and return the new table.

        :param rules: list of rule dicts, an empty list clears them
        :param seed: makes the broker's probability rolls repeatable
        """
        body = {'rules': rules}
        if seed is not None:
            body['seed'] = seed
        return request_json(self._broker_url(broker_id) + '/faults', 'POST', body)

    def cluster_status(self):
        """Return the controller's view next to each replica's own log.

        A replica that can't be reached shows as None. A partition without a route
        has no leader, no epoch and an empty ISR.
        """
        # Ask the controller which brokers exist and are alive
        metadata = self.metadata()
        brokers = metadata['brokers']
        health = request_json(self.controller_url + '/health')
        alive = health['alive_brokers']

        # Collect the route and every replica's log for each partition
        partitions = []
        for topic, spec in metadata['topics'].items():
            for partition in range(spec['partitions']):
                try:
                    route = self.route(topic, partition)
                except APIError as exc:
                    route = {'leader': None, 'leader_epoch': None, 'isr': [],
                             'unavailable': str(exc)}
                logs = {}
                for broker_id in replica_ids(list(brokers), partition,
                                             spec['replication_factor']):
                    query = urlencode({'topic': topic, 'partition': partition})
                    try:
                        logs[broker_id] = request_json(brokers[broker_id] + '/status?' + query,
                                                       timeout=STATUS_TIMEOUT_SECONDS)
                    except APIError:
                        logs[broker_id] = None
                partitions.append({'topic': topic, 'partition': partition,
                                   'leader': route['leader'],
                                   'leader_epoch': route['leader_epoch'],
                                   'isr': route['isr'], 'replicas': logs,
                                   'election': route.get('election'),
                                   'unavailable': route.get('unavailable')})

        # Collect each broker's fault rules
        faults = {}
        for broker_id, url in brokers.items():
            try:
                faults[broker_id] = request_json(url + '/faults',
                                                 timeout=STATUS_TIMEOUT_SECONDS)['rules']
            except APIError:
                faults[broker_id] = None
        return {'brokers': brokers, 'alive_brokers': alive, 'partitions': partitions,
                'faults': faults, 'heartbeat_age': health.get('heartbeat_age', {}),
                'heartbeat_timeout': health.get('heartbeat_timeout')}

    def join_group(self, group, topic, member_id):
        """Join a consumer group, or refresh an existing membership.

        Returns:
            dict with group, topic, generation, member_id, join_id, assignment,
            members and session_timeout.

        Raises:
            APIError: 409 if the group consumes another topic, 400 for an unknown topic.
        """
        body = {'group': group, 'topic': topic, 'member_id': member_id}
        return request_json(self.controller_url + '/group/join', 'POST', body)

    def group_heartbeat(self, group, member_id, generation, join_id):
        """Keep a group membership alive and return the current generation and assignment.

        Raises:
            APIError: 404 if the coordinator no longer knows the member, 409 if
                join_id is from an older join.
        """
        body = {'group': group, 'member_id': member_id, 'generation': generation,
                'join_id': join_id}
        return request_json(self.controller_url + '/group/heartbeat', 'POST', body)

    def leave_group(self, group, member_id, join_id):
        """Leave a consumer group so its partitions move to the other members."""
        body = {'group': group, 'member_id': member_id, 'join_id': join_id}
        return request_json(self.controller_url + '/group/leave', 'POST', body)

    def commit_group_offset(self, group, member_id, generation, topic, partition, offset,
                            join_id):
        """Commit the next offset to read for a partition the member owns.

        Raises:
            APIError: 404 for an unknown member, 409 if the join_id or generation
                is old, the partition belongs to another member, or the offset is
                below the committed one.
        """
        body = {'group': group, 'member_id': member_id, 'generation': generation,
                'topic': topic, 'partition': partition, 'offset': offset, 'join_id': join_id}
        return request_json(self.controller_url + '/group/commit', 'POST', body)

    def group_offsets(self, group):
        """Return a group's committed offsets, keyed by partition as a string."""
        query = urlencode({'group': group})
        return request_json(self.controller_url + '/group/offsets?' + query)

    def groups(self):
        """Return the state of every consumer group."""
        return request_json(self.controller_url + '/groups')

    def report_stats(self, client_id, kind, topic, counts):
        """Send a client's cumulative per-partition counts to the controller.

        Args:
            client_id: Id of the reporting producer or consumer.
            kind: 'producer' or 'consumer'.
            topic: Topic the counts are for.
            counts: dict of partition to records counted so far.
        """
        body = {'client_id': client_id, 'kind': kind, 'topic': topic,
                'counts': {str(partition): count for partition, count in counts.items()}}
        return request_json(self.controller_url + '/stats', 'POST', body)

    def stats(self):
        """Return produced and consumed counts per partition, summed over all clients."""
        return request_json(self.controller_url + '/stats')

    def _partition_count(self, topic):
        """Return how many partitions a topic has."""
        topics = self.metadata()['topics']
        if topic not in topics:
            raise ValueError(f"unknown topic {topic!r} (known: {', '.join(topics)})")
        return topics[topic]['partitions']

    def _leader_url(self, topic, partition):
        """Return the URL of a partition's leader."""
        route = self.route(topic, partition)
        return route['brokers'][route['leader']]

    def _broker_url(self, broker_id):
        """Return the URL of a broker."""
        brokers = self.metadata()['brokers']
        if broker_id not in brokers:
            raise ValueError(f"unknown broker {broker_id!r} (known: {', '.join(brokers)})")
        return brokers[broker_id]


class Producer:
    """Write records under one producer id, numbering them per (topic, partition).

    Retries resend the same sequence, so a record is stored at most once. Safe to
    share between threads. Writes to one partition run one at a time, writes to
    different partitions run in parallel. A partition moves to a new producer id
    after a failed write, so read the id of a record from the reply.

    With report_stats=True, the number of records attempted per partition is sent
    to the controller's /stats at most once a second (see StatsReporter). A record
    counts once when it is first sent, whatever its retries or outcome, unless
    the broker rejects it as a bad request (400), which stores nothing.

    Kafka reference: TransactionManager (producer id and per-partition sequence numbers).
    """

    def __init__(self, client, producer_id=None,
                 first_sequence=0, report_stats=False):
        if type(first_sequence) is not int or first_sequence < 0:
            raise ValueError(f'first_sequence must be a non-negative integer, '
                             f'got {first_sequence!r}')
        self.client = client
        self.producer_id = producer_id or uuid.uuid4().hex
        self.first_sequence = first_sequence
        self._lock = threading.Lock()
        self._partitions = {}
        self._partition_counts = {}
        self._stats = StatsReporter(client, self.producer_id, 'producer') if report_stats \
            else None

    def produce(self, topic, value, key=None,
                partition=None, acks=DEFAULT_ACKS, retries=3):
        """Write one record and return the leader's reply, as ClusterClient.produce does."""
        if partition is None:
            partition = partition_for_key(key, self._partition_count(topic), value)
        if self._stats is not None:
            self._stats.add(topic, partition)
            self._stats.maybe_report()
        state = self._partition_state(topic, partition)
        with state['lock']:
            try:
                reply = self.client.produce(topic, value, key, partition, acks, retries,
                                            state['producer_id'], state['next'])
            except APIError as exc:
                if exc.status == HTTPStatus.BAD_REQUEST:
                    # The broker refused the request before storing anything, and a
                    # 400 is never retried, so the record was not produced
                    if self._stats is not None:
                        self._stats.add(topic, partition, -1)
                    raise
                state.update(producer_id=uuid.uuid4().hex, next=0)
                raise
            except BaseException:
                # The record may or may not be stored, and an attempt may still be queued
                # at the leader. So the next record uses a new producer id at sequence 0
                # Kafka reference: TransactionManager bumps the producer epoch in this case
                state.update(producer_id=uuid.uuid4().hex, next=0)
                raise
            state['next'] += 1
            return reply

    def flush_stats(self):
        """Send the produced counts to the controller now, if report_stats is on."""
        if self._stats is not None:
            self._stats.report(wait=True)

    def _partition_state(self, topic, partition):
        """Return the lock, producer id and next sequence of a partition."""
        with self._lock:
            return self._partitions.setdefault(
                (topic, partition),
                {'lock': threading.Lock(), 'producer_id': self.producer_id,
                 'next': self.first_sequence})

    def _partition_count(self, topic):
        """Return a topic's partition count, asking the controller only once."""
        # Topics are fixed in the config, so one request per topic is enough
        with self._lock:
            count = self._partition_counts.get(topic)
        if count is None:
            count = self.client._partition_count(topic)
            with self._lock:
                self._partition_counts[topic] = count
        return count


class Consumer:
    """Read records from a partition and keep the offsets in a JSON file on disk.

    Offsets are next-to-read positions, one file per consumer id.

    Kafka reference: KafkaConsumer.position / seek / commit (Java client, kafka-python,
    confluent-kafka-python).
    """

    def __init__(self, client, consumer_id, state_dir):
        # The id becomes a file name, so it must stay inside state_dir
        if not consumer_id or '/' in consumer_id or '..' in consumer_id:
            raise ValueError(f'invalid consumer id {consumer_id!r}: it is used as a file name, '
                             "so it must be non-empty and contain no '/' or '..'")

        self.client = client
        self.offsets_path = Path(state_dir) / f'{consumer_id}.json'
        self.offsets_path.parent.mkdir(parents=True, exist_ok=True)
        self.offsets = {}
        if self.offsets_path.exists():
            try:
                self.offsets = json.loads(self.offsets_path.read_text())
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f'offset file {self.offsets_path} is not valid JSON: {exc}') from exc

    @staticmethod
    def _offset_key(topic, partition):
        """Return the key of a partition in the offsets file."""
        return f'{topic}:{partition}'

    def position(self, topic, partition):
        """Return the next offset to read."""
        return self.offsets.get(self._offset_key(topic, partition), 0)

    def fetch(self, topic, partition, limit=100):
        """Return the records after the current position."""
        start = self.position(topic, partition)
        return self.client.fetch(topic, partition, start, limit)['records']

    def commit(self, topic, partition, next_offset):
        """Save next_offset as the new position, if it is a valid one."""
        # type() rather than isinstance, because True and False are ints too
        if type(next_offset) is not int:
            raise ValueError(f'offset must be an integer, got {next_offset!r}')
        current = self.position(topic, partition)
        if next_offset < current:
            raise ValueError(f'cannot commit {next_offset} for {topic}:{partition}: it is behind '
                             f'the current position {current}. Use seek to move backward.')

        # committed_offset is the last committed record, so one past it is the limit
        last_committed = self.client.fetch(topic, partition, next_offset, 1)['committed_offset']
        if next_offset > last_committed + 1:
            raise ValueError(f'cannot commit {next_offset} for {topic}:{partition}: the last '
                             f'committed record is {last_committed}, so the highest valid '
                             f'offset to commit is {last_committed + 1}')
        self.offsets[self._offset_key(topic, partition)] = next_offset
        self._save()

    def seek(self, topic, partition, next_offset):
        """Move the position to next_offset, forward or backward."""
        if type(next_offset) is not int or next_offset < 0:
            raise ValueError(f'seek offset must be a non-negative integer, got {next_offset!r}')
        self.offsets[self._offset_key(topic, partition)] = next_offset
        self._save()

    def _save(self):
        # Write a temp file, fsync it, then rename it over the old one, so a crash
        # leaves either the old offsets or the new ones, never half a file
        temp_path = self.offsets_path.with_suffix('.tmp')
        with temp_path.open('w') as out:
            json.dump(self.offsets, out, sort_keys=True)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temp_path, self.offsets_path)


class StatsReporter:
    """Send a client's cumulative per-partition counts to the controller's /stats.

    maybe_report() posts at most once per STATS_REPORT_SECONDS, from whichever
    thread calls it. A report that fails is dropped, since the next one carries
    the totals anyway.
    """

    def __init__(self, client, client_id, kind):
        self.client = client
        self.client_id = client_id
        self.kind = kind
        self.counts = {}
        self._lock = threading.Lock()
        self._report_lock = threading.Lock()
        self._last_report = 0.0

    def add(self, topic, partition, count=1):
        """Add count records to a partition's total, or take them back with a negative count."""
        with self._lock:
            partitions = self.counts.setdefault(topic, {})
            total = partitions.get(partition, 0) + count
            if total:
                partitions[partition] = total
            else:
                # Nothing was produced there, maybe because the partition does not exist.
                # The controller refuses a whole report that names a partition it doesn't
                # know, so keeping a 0 for it would stop every later report.
                partitions.pop(partition, None)

    def maybe_report(self):
        """Report the totals if the last report is old enough."""
        if time.monotonic() - self._last_report >= STATS_REPORT_SECONDS:
            self.report()

    def report(self, wait=False):
        """Report the totals now.

        Args:
            wait: If another thread is reporting, wait for it and report after
                it. Otherwise leave the report to that thread.
        """
        # One report at a time, so an older snapshot never lands after a newer one
        if not self._report_lock.acquire(blocking=wait):
            return
        try:
            self._last_report = time.monotonic()
            with self._lock:
                snapshot = {topic: dict(counts) for topic, counts in self.counts.items()}
            for topic, counts in snapshot.items():
                try:
                    self.client.report_stats(self.client_id, self.kind, topic, counts)
                except APIError:
                    # The controller is unreachable; the next report has the totals
                    pass
        finally:
            self._report_lock.release()


class GroupConsumer:
    """Consume a topic as one member of a consumer group.

    poll() sends a heartbeat every third of the coordinator's session timeout,
    so call it more often than that. Delivery is at-least-once: after a
    rebalance or a crash the records past the last commit are delivered again,
    so processing must be idempotent. With report_stats=True the records poll()
    returns are counted in the controller's /stats.

    Kafka reference: KafkaConsumer.subscribe / poll / commitSync and
    ConsumerCoordinator (Java client).
    """

    def __init__(self, client, group, topic, member_id=None, report_stats=False):
        self.client = client
        self.group = group
        self.topic = topic
        self.member_id = member_id or f'{group}-{uuid.uuid4().hex[:8]}'
        self.generation = None
        self.join_id = None
        self.assignment = []
        # Next offset to read per partition. Starts at the group's committed offsets
        # and is dropped on every rebalance.
        self._positions = None
        self._last_heartbeat = 0.0
        # Set from the session timeout in the join reply
        self._heartbeat_seconds = 0.0
        self._stats = StatsReporter(client, self.member_id, 'consumer') if report_stats \
            else None

    def join(self):
        """Join the group, or join again, and take the assignment it hands out.

        Returns:
            The controller's reply, with generation, assignment and members.

        Raises:
            APIError: If the controller refuses the join or can't be reached.
        """
        reply = self.client.join_group(self.group, self.topic, self.member_id)
        self._start_generation(reply)
        return reply

    def heartbeat(self):
        """Tell the coordinator this member is alive, and pick up a rebalance if there was one.

        Joins the group again if the coordinator dropped this member.
        """
        if self.generation is None:
            self.join()
            return
        try:
            reply = self.client.group_heartbeat(self.group, self.member_id, self.generation,
                                                self.join_id)
        except APIError as exc:
            if exc.status not in GROUP_REJOIN_STATUSES:
                raise
            # A missed session timeout, or another process joined with our member id
            self.join()
            return
        self._last_heartbeat = time.monotonic()
        if reply['generation'] != self.generation:
            self._start_generation(reply)

    def poll(self, limit=100):
        """Return the next records from this member's partitions.

        Heartbeats first if one is due. A partition whose leader can't be reached
        is skipped and read on a later poll.

        Args:
            limit: Most records to return, split evenly between the partitions.

        Returns:
            list of records, each with a ``partition`` key added. Empty if there
            is nothing new or the controller can't be reached.

        Raises:
            APIError: For errors that retrying won't fix, such as an unknown topic.
        """
        try:
            if self.generation is None or \
                    time.monotonic() - self._last_heartbeat >= self._heartbeat_seconds:
                self.heartbeat()
            if self._positions is None:
                committed = self.client.group_offsets(self.group)['offsets']
                self._positions = {partition: committed.get(str(partition), 0)
                                   for partition in self.assignment}
        except APIError as exc:
            if exc.status != UNAVAILABLE:
                raise
            # The controller is unreachable, so try again on the next poll
            return []

        # Read each partition from its position
        records = []
        share = max(1, limit // max(1, len(self.assignment)))
        for partition in self.assignment:
            try:
                reply = self.client.fetch(self.topic, partition, self._positions[partition], share)
            except APIError as exc:
                # No leader right now, or it is moving: read this partition next time
                if exc.status not in (NOT_LEADER, UNAVAILABLE):
                    raise
                continue
            for record in reply['records']:
                records.append(dict(record, partition=partition))
            if reply['records']:
                self._positions[partition] = reply['records'][-1]['offset'] + 1
                if self._stats is not None:
                    self._stats.add(self.topic, partition, len(reply['records']))

        if self._stats is not None:
            self._stats.maybe_report()
        return records

    def commit(self, records=None):
        """Commit the next offsets to read for this member's partitions.

        Args:
            records: Records returned by poll, a dict of partition to next offset,
                or None to commit everything poll has returned so far.

        Returns:
            True if every offset was committed. False if the controller can't be
            reached, if some partitions were already moved to another member, or
            if the coordinator fenced the commit because the group rebalanced.
            After a fence the next poll joins again and reads from the last
            committed offsets, so those records are delivered again.
        """
        if self.generation is None:
            return False
        if records is None:
            offsets = dict(self._positions or {})
        elif isinstance(records, dict):
            offsets = {int(partition): offset for partition, offset in records.items()}
        else:
            offsets = {}
            for record in records:
                partition = record['partition']
                offsets[partition] = max(offsets.get(partition, 0), record['offset'] + 1)

        committed_all = True
        for partition, offset in sorted(offsets.items()):
            # Records of a partition that moved away during poll go to its new owner
            if partition not in self.assignment:
                committed_all = False
                continue
            try:
                self.client.commit_group_offset(self.group, self.member_id, self.generation,
                                                self.topic, partition, offset, self.join_id)
            except APIError as exc:
                if exc.status in GROUP_REJOIN_STATUSES:
                    # Treat a fence as a rebalance: forget the assignment and positions,
                    # and join again on the next poll
                    self._drop_assignment()
                    return False
                if exc.status == UNAVAILABLE:
                    return False
                raise
        return committed_all

    def close(self):
        """Leave the group so the other members take over its partitions right away."""
        if self._stats is not None:
            self._stats.report(wait=True)
        try:
            if self.join_id is not None:
                self.client.leave_group(self.group, self.member_id, self.join_id)
        except APIError as exc:
            # Already dropped, fenced by a newer join, or the controller is down and
            # the session timeout will drop it
            if exc.status not in (*GROUP_REJOIN_STATUSES, UNAVAILABLE):
                raise
        finally:
            self._drop_assignment()
            self.join_id = None

    def _start_generation(self, reply):
        """Take the generation and assignment from a join or heartbeat reply."""
        self.generation = reply['generation']
        self.join_id = reply['join_id']
        self.assignment = list(reply['assignment'])
        self._heartbeat_seconds = reply['session_timeout'] / GROUP_HEARTBEATS_PER_SESSION
        self._positions = None
        self._last_heartbeat = time.monotonic()

    def _drop_assignment(self):
        """Forget the generation, assignment and positions."""
        self.generation = None
        self.assignment = []
        self._positions = None
