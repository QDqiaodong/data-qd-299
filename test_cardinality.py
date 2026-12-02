import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from cardinality import MAX_COUNT, Counter, Snapshot
from demo import exercise


class CardinalityTests(unittest.TestCase):
    def test_over_budget_labels_share_overflow_across_restart(self):
        with TemporaryDirectory() as tmp:
            snapshot = exercise(Path(tmp) / 'metrics.db')
            self.assertEqual(snapshot, Snapshot((('api', 9), ('worker', 3)), 10))
            self.assertEqual(snapshot.total, 22)

    def test_concurrent_admissions_never_allocate_the_same_slot_twice(self):
        with TemporaryDirectory() as tmp, ThreadPoolExecutor(max_workers=2) as workers:
            store = Counter(Path(tmp) / 'metrics.db', 1)
            ready = Barrier(2, timeout=2)

            def record(label):
                ready.wait()
                return store.observe(label, 3)

            labels = list(workers.map(record, ('api', 'worker')))
            admitted = next(label for label in labels if label is not None)
            self.assertEqual(labels.count(None), 1)
            self.assertEqual(store.snapshot(), Snapshot(((admitted, 3),), 3))

    def test_overflow_count_rejection_keeps_the_exact_snapshot(self):
        with TemporaryDirectory() as tmp:
            store = Counter(Path(tmp) / 'metrics.db', 0)
            store.observe('label-a', MAX_COUNT)
            with self.assertRaises(OverflowError):
                store.observe('label-b')
            self.assertEqual(store.snapshot(), Snapshot((), MAX_COUNT))
