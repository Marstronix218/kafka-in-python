"""Tests for the on-disk partition log."""

import json
import tempfile
import unittest
from pathlib import Path

from eventlog.storage import PartitionLog


def record(offset, value='value'):
    """Build a record dict."""
    return {'offset': offset, 'key': 'key', 'value': value, 'timestamp': 123.0}


def producer_record(offset, producer_id, sequence):
    """Build a record dict that carries a producer id and sequence."""
    return {**record(offset), 'producer_id': producer_id, 'sequence': sequence}


class PartitionLogTests(unittest.TestCase):
    """Append, commit, truncate and recover a PartitionLog."""

    def setUp(self):
        self._temporary_directory = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._temporary_directory.name)

    def tearDown(self):
        self._temporary_directory.cleanup()

    def test_append_commit_and_restart(self):
        log = PartitionLog(self.data_dir, 'orders', 0)
        log.append(record(0, 'first'))
        log.append(record(1, 'second'))

        self.assertEqual(log.last_offset, 1)
        self.assertEqual(log.committed_offset, -1)
        self.assertEqual(log.get(1), record(1, 'second'))
        self.assertEqual(log.read(0), [])

        # Only committed records are readable
        log.commit(0)
        self.assertEqual(log.read(0), [record(0, 'first')])
        self.assertEqual(log.read(1), [])

        # Reopen the log from disk
        restarted = PartitionLog(self.data_dir, 'orders', 0)
        self.assertEqual(restarted.last_offset, 1)
        self.assertEqual(restarted.committed_offset, 0)
        self.assertEqual(restarted.read(0, limit=10), [record(0, 'first')])

    def test_duplicate_append_is_idempotent_and_gaps_are_rejected(self):
        log = PartitionLog(self.data_dir, 'events', 2)
        first = record(0)
        log.append(first)
        log.append(first.copy())

        self.assertEqual(log.last_offset, 0)
        self.assertEqual(log._data_path.read_text(encoding='utf-8').count("\n"), 1)
        with self.assertRaisesRegex(ValueError, 'expected offset 1'):
            log.append(record(2))

    def test_conflicting_uncommitted_suffix_is_replaced(self):
        log = PartitionLog(self.data_dir, 'events', 0)
        for offset in range(3):
            log.append(record(offset, f'old-{offset}'))
        log.commit(0)

        log.append(record(1, 'new-1'))

        self.assertEqual(log.last_offset, 1)
        self.assertEqual(log.get(1), record(1, 'new-1'))
        self.assertIsNone(log.get(2))
        with self.assertRaisesRegex(ValueError, 'committed'):
            log.append(record(0, 'different'))

    def test_truncate_rewrites_durably_and_protects_committed_entries(self):
        log = PartitionLog(self.data_dir, 'events', 0)
        for offset in range(4):
            log.append(record(offset))
        log.commit(1)
        log.truncate_from(3)

        restarted = PartitionLog(self.data_dir, 'events', 0)
        self.assertEqual(restarted.last_offset, 2)
        self.assertEqual(restarted.committed_offset, 1)
        with self.assertRaisesRegex(ValueError, 'committed'):
            restarted.truncate_from(1)

    def test_committed_record_cannot_be_replaced_even_after_restart(self):
        log = PartitionLog(self.data_dir, 'events', 0)
        log.append(record(0, 'committed'))
        log.commit(0)

        restarted = PartitionLog(self.data_dir, 'events', 0)
        self.assertEqual(restarted.committed_offset, 0)
        with self.assertRaisesRegex(ValueError, 'cannot replace a committed record'):
            restarted.append(record(0, 'conflict'))

        self.assertEqual(restarted.get(0), record(0, 'committed'))
        self.assertEqual(restarted.read(0), [record(0, 'committed')])

    def test_startup_recovers_a_torn_trailing_line(self):
        log = PartitionLog(self.data_dir, 'events', 0)
        log.append(record(0))

        # Simulate a crash in the middle of a write
        with log._data_path.open('ab') as stream:
            stream.write(b'{"offset":1,"key":"key"')

        recovered = PartitionLog(self.data_dir, 'events', 0)
        self.assertEqual(recovered.last_offset, 0)
        recovered.append(record(1, 'recovered'))

        lines = recovered._data_path.read_text(encoding='utf-8').splitlines()
        self.assertEqual([json.loads(line)['offset'] for line in lines], [0, 1])

    def test_invalid_operations_do_not_change_state(self):
        log = PartitionLog(self.data_dir, 'events', 0)
        log.append(record(0))
        log.commit(0)

        with self.assertRaisesRegex(ValueError, 'backwards'):
            log.commit(-1)
        with self.assertRaisesRegex(ValueError, 'beyond'):
            log.commit(1)
        with self.assertRaisesRegex(ValueError, 'required fields'):
            log.append({'offset': 1})

        self.assertEqual(log.last_offset, 0)
        self.assertEqual(log.committed_offset, 0)

    def test_producer_sequences_are_rebuilt_from_the_log_on_restart(self):
        log = PartitionLog(self.data_dir, 'events', 0)
        log.append(record(0))
        for offset in range(1, 8):
            log.append(producer_record(offset, 'p', offset + 9))
        log.append(producer_record(8, 'q', 0))
        # Only the last 5 records of each producer are kept
        expected = [(12, 3), (13, 4), (14, 5), (15, 6), (16, 7)]
        self.assertEqual(expected, log.producer_sequences('p'))

        restarted = PartitionLog(self.data_dir, 'events', 0)

        self.assertEqual(expected, restarted.producer_sequences('p'))
        self.assertEqual([(0, 8)], restarted.producer_sequences('q'))
        self.assertEqual([], restarted.producer_sequences('unknown'))

    def test_truncation_and_replacement_roll_producer_sequences_back(self):
        log = PartitionLog(self.data_dir, 'events', 0)
        for offset in range(7):
            log.append(producer_record(offset, 'p', offset))
        log.commit(1)

        log.truncate_from(3)
        self.assertEqual([(0, 0), (1, 1), (2, 2)], log.producer_sequences('p'))

        # A different record at offset 2 replaces the old one and its sequence
        log.append(producer_record(2, 'q', 40))
        self.assertEqual([(0, 0), (1, 1)], log.producer_sequences('p'))
        self.assertEqual([(40, 2)], log.producer_sequences('q'))
        self.assertEqual([(40, 2)], PartitionLog(self.data_dir, 'events', 0)
                         .producer_sequences('q'))


if __name__ == '__main__':
    unittest.main()
