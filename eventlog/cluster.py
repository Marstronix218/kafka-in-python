"""Start a controller and brokers as local subprocesses, for the benchmark, the demo and
the chaos test."""

import json
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from .client import ClusterClient
from .common import APIError, request_json


ROOT = Path(__file__).resolve().parents[1]
STARTUP_SECONDS = 10.0


def free_ports(count):
    """Return count ports that were free a moment ago, all different."""
    # Keep every socket open until the end, so the OS can't hand out a port twice
    sockets = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind(('127.0.0.1', 0))
            sockets.append(sock)
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def wait_until(condition, timeout, what, interval=0.05):
    """Call condition until it returns something truthy, and return that.

    APIError and OSError count as 'not yet'. Raises TimeoutError naming `what`.
    """
    deadline = time.monotonic() + timeout
    last_error = None
    while True:
        try:
            result = condition()
            if result:
                return result
        except (APIError, OSError) as exc:
            last_error = exc
        if time.monotonic() >= deadline:
            detail = f' (last error: {last_error})' if last_error else ''
            raise TimeoutError(f'timed out after {timeout:g}s waiting for {what}{detail}')
        time.sleep(interval)


class LocalCluster:
    """A controller and some brokers (b1, b2, ...) running on this machine.

    Use as a context manager, or call start() and stop(). Each process is
    `python -m eventlog ...` on a free port, and its output goes to
    <work_dir>/logs/<name>.log. stop() terminates every process and removes the
    work directory if this object made it.
    """

    def __init__(self, brokers=3, topics=None, heartbeat_timeout=2.0, work_dir=None,
                 group_session_timeout=3.0):
        # One topic by default, replicated on every broker up to three
        if topics is None:
            topics = {'events': {'partitions': 3, 'replication_factor': min(3, brokers)}}

        self._own_dir = work_dir is None
        self.work_dir = Path(tempfile.mkdtemp(prefix='eventlog-')) if work_dir is None \
            else Path(work_dir)
        try:
            self.work_dir.mkdir(parents=True, exist_ok=True)
            (self.work_dir / 'logs').mkdir(exist_ok=True)

            controller_port, *broker_ports = free_ports(brokers + 1)
            self.controller_url = f'http://127.0.0.1:{controller_port}'
            self.broker_urls = {f'b{index}': f'http://127.0.0.1:{port}'
                                for index, port in enumerate(broker_ports, start=1)}
            self.heartbeat_timeout = heartbeat_timeout
            self.group_session_timeout = group_session_timeout
            self.config = {'brokers': self.broker_urls, 'topics': topics}
            self.config_path = self.work_dir / 'config.json'
            self.config_path.write_text(json.dumps(self.config, indent=2), encoding='utf-8')
        except BaseException:
            # Nothing is running yet, and the caller never gets an object to stop()
            if self._own_dir:
                shutil.rmtree(self.work_dir, ignore_errors=True)
            raise
        self.processes = {}
        self.client = ClusterClient(self.controller_url)

    def __enter__(self):
        try:
            self.start()
        except BaseException:
            self.stop()
            raise
        return self

    def __exit__(self, *exc_info):
        self.stop()

    def start(self):
        """Start the controller and every broker, then wait for a full ISR everywhere."""
        # Controller first
        port = self.controller_url.rsplit(':', 1)[1]
        self._spawn('controller', 'controller', '--config', str(self.config_path),
                    '--port', port, '--heartbeat-timeout', str(self.heartbeat_timeout),
                    '--group-session-timeout', str(self.group_session_timeout))
        self._wait_for_process('controller', lambda: request_json(self.controller_url + '/health'))

        # Then every broker, started together and waited for one by one
        for broker_id in self.broker_urls:
            self.start_broker(broker_id, wait=False)
        for broker_id in self.broker_urls:
            self._wait_for_process(
                broker_id, lambda url=self.broker_urls[broker_id]: request_json(url + '/health'))

        self.wait_for_full_isr(STARTUP_SECONDS)

    def start_broker(self, broker_id, wait=True):
        """Start (or restart) a broker on its old port and data directory."""
        if self.running(broker_id):
            raise ValueError(f'broker {broker_id} is already running')
        port = self.broker_urls[broker_id].rsplit(':', 1)[1]
        self._spawn(broker_id, 'broker', '--config', str(self.config_path), '--id', broker_id,
                    '--controller', self.controller_url, '--port', port,
                    '--data-dir', str(self.data_dir(broker_id)))
        if wait:
            self._wait_for_process(
                broker_id, lambda: request_json(self.broker_urls[broker_id] + '/health'))

    def data_dir(self, broker_id):
        """Where a broker keeps its partition files. Removed by stop()."""
        return self.work_dir / 'data' / broker_id

    def kill_broker(self, broker_id):
        """SIGKILL a broker: no shutdown code runs, as in a crash or power loss."""
        process = self.processes[broker_id]
        process.kill()
        process.wait(timeout=5)

    def stop_broker(self, broker_id):
        """SIGTERM a broker and wait for it to exit."""
        _terminate(self.processes[broker_id])

    def start_process(self, name, *arguments):
        """Start another `python -m eventlog <arguments>` process, such as a consumer.

        Its output goes to <work_dir>/logs/<name>.log, and stop() stops it with the
        rest of the cluster.
        """
        if self.running(name):
            raise ValueError(f'process {name} is already running')
        self._spawn(name, *arguments)

    def kill_process(self, name):
        """SIGKILL a process started with start_process."""
        process = self.processes[name]
        process.kill()
        process.wait(timeout=5)

    def stop_process(self, name):
        """SIGTERM a process started with start_process and wait for it to exit."""
        _terminate(self.processes[name])

    def running(self, name):
        """Return True if the named process is still alive."""
        process = self.processes.get(name)
        return process is not None and process.poll() is None

    def stop(self):
        """Stop every process, then remove the work directory if this object made it."""
        # Ask everything to terminate first, then wait for each one
        for name in reversed(list(self.processes)):
            if self.running(name):
                self.processes[name].terminate()
        for process in self.processes.values():
            _terminate(process)
        if self._own_dir:
            shutil.rmtree(self.work_dir, ignore_errors=True)

    def partitions(self):
        """Return every (topic, partition) pair in the config."""
        return [(topic, partition) for topic, spec in self.config['topics'].items()
                for partition in range(spec['partitions'])]

    def wait_for_full_isr(self, timeout=30.0):
        """Wait until every partition has a leader and all its replicas in the ISR."""
        def full():
            for topic, partition in self.partitions():
                route = self.client.route(topic, partition)
                if route['leader'] is None or len(route['isr']) < len(route['replicas']):
                    return False
            return True
        wait_until(full, timeout, 'every partition to have a leader and a full ISR')

    def leader(self, topic, partition):
        """Return the id of a partition's leader."""
        return self.client.route(topic, partition)['leader']

    def _spawn(self, name, *arguments):
        """Start `python -m eventlog <arguments>` and keep its process under name."""
        log = (self.work_dir / 'logs' / f'{name}.log').open('ab')
        try:
            self.processes[name] = subprocess.Popen(
                [sys.executable, '-m', 'eventlog', *arguments], cwd=ROOT,
                stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        finally:
            # The child has its own copy of the file descriptor
            log.close()

    def _wait_for_process(self, name, ready):
        """Wait until ready() succeeds, failing early if the process exits."""
        def check():
            code = self.processes[name].poll()
            if code is not None:
                log = (self.work_dir / 'logs' / f'{name}.log').read_text(errors='replace')
                raise RuntimeError(f'{name} exited with code {code} during startup:\n{log}')
            return ready()
        wait_until(check, STARTUP_SECONDS, f'{name} to answer /health')


def _terminate(process):
    """Terminate a process, killing it if it ignores SIGTERM for three seconds."""
    if process.poll() is None:
        process.terminate()
    try:
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=3)
