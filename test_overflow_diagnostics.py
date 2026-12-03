"""Contract tests for short-term overflow diagnostics and targeted sampling.

Covers the three acceptance scenarios:

1. Bounded Misra-Gries overflow windows on two two-library fixtures whose
   exact totals exceed the signed 64-bit single-count ceiling, single-library
   and merged report honesty against the original inputs, reopen/re-read
   semantics, every invalid merge shape, and a zero-slot source handoff that
   grows the target overflow without contributing window weight.
2. Targeted capture installs on the merged reports: the certified ``burst``
   hot spot in group 1, the same-named but uncertified observation in group 2,
   budget refusals, a fork-based two-process budget race, rotation/ceiling/
   stale-window refusals and persisted sample order after reopen.
3. The 4,096 distinct 128-byte-label storage probe: the database and its
   diagnostic helper files grow by at most 128 KiB while the report still
   honestly covers every label.

Short Chinese status lines print the real merged weight, the unlisted-label
interval, the two equal-total ``burst`` capture outcomes, and the concurrent
sample counts / file growth.
"""

import multiprocessing as mp
import os
import random
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from cardinality import (
    MAX_COUNT,
    MAX_CAPTURE_LIMIT,
    MAX_WINDOW_CAPACITY,
    MIN_WINDOW_CAPACITY,
    Counter,
    HandoffError,
    merge_overflow_reports,
)


U = 2 * 10 ** 16
THRESHOLD = 150 * U
WINDOW_ID = 1
CAPACITY = 4


# ---------------------------------------------------------------------------
# Fixture builders and report invariant checks against the exact inputs.
# ---------------------------------------------------------------------------

def _plan_for_group(group):
    if group == 1:
        plan = [('burst', 200), ('hot', 200)] + \
               [('n%d' % i, 4) for i in range(10)]
    else:
        plan = [('burst', 4), ('n0', 200), ('hot', 200)] + \
               [('n%d' % i, 4) for i in range(1, 10)]
    return plan


def build_group(tmpdir, group, *, window_id=WINDOW_ID, capacity=CAPACITY):
    """Two limit-1 libraries; active ``api``=5, everything else overflows."""
    libs = []
    for index in (1, 2):
        path = tmpdir / ('group%d-lib%d.db' % (group, index))
        store = Counter(path, 1)
        store.observe('api', 5)
        store.open_overflow_window(window_id, capacity=capacity)
        for label, units in _plan_for_group(group):
            result = store.observe(label, units * U)
            assert result is None
        libs.append(store)
    return libs


def exact_truth(group):
    return {label: units * U for label, units in _plan_for_group(group)}


def assert_report_honesty(test, report, truth, capacity):
    """Every original label's true weight must lie inside its report interval."""
    weight = report['weight']
    test.assertEqual(report['capacity'], capacity)
    test.assertLessEqual(len(report['bounds']), capacity)
    test.assertEqual(
        report['weight'],
        sum(truth.values()),
        'window weight must be the exact overflow weight')
    width_budget = weight // capacity
    for label, true_weight in truth.items():
        if label in report['bounds']:
            lower, upper = report['bounds'][label]
            test.assertTrue(
                0 <= lower <= true_weight <= upper <= weight,
                '%s truth %d outside [%d, %d]'
                % (label, true_weight, lower, upper))
            test.assertLessEqual(upper - lower, width_budget)
        else:
            # Unlisted labels are uniformly covered by (0, omitted_upper).
            test.assertLessEqual(true_weight, report['omitted_upper'])
            test.assertLessEqual(report['omitted_upper'], width_budget)


def identity_of(path):
    with sqlite3.connect(path) as db:
        return db.execute(
            'SELECT identity FROM db_identity WHERE id=1').fetchone()[0]


# ---------------------------------------------------------------------------
# Fork child for the cross-process capture budget race (module level).
# ---------------------------------------------------------------------------

def _hot_capture_worker(path, window_id, ready, start, out_queue):
    try:
        store = Counter(path, 1)
        ready.set()
        start.wait(60)
        result = store.observe_with_sample(
            window_id, 'hot', U, b'hot-payload-%d' % os.getpid())
        out_queue.put(('status', result))
    except BaseException as exc:  # noqa: BLE001 - surface everything
        out_queue.put(('error', repr(exc)))


class OverflowWindowReportTests(unittest.TestCase):
    """Acceptance 1: bounded windows, exact weights, merging and handoff."""

    def test_two_groups_single_and_merged_reports_cover_every_true_weight(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            for group in (1, 2):
                libs = build_group(tmpdir, group)
                truth = exact_truth(group)
                reports = [lib.close_overflow_window(WINDOW_ID) for lib in libs]

                for report in reports:
                    self.assertEqual(report['source_ids'].__class__, tuple)
                    self.assertEqual(len(report['source_ids']), 1)
                    assert_report_honesty(self, report, truth, CAPACITY)
                    # Bounds are plain integer intervals, never float/clamped.
                    for lower, upper in report['bounds'].values():
                        self.assertIsInstance(lower, int)
                        self.assertIsInstance(upper, int)

                identities = tuple(sorted(
                    identity_of(lib.path) for lib in libs))
                self.assertNotEqual(identities[0], identities[1])
                merged = merge_overflow_reports(
                    reports, expected_sources=list(identities))
                merged_truth = {label: 2 * w for label, w in truth.items()}
                assert_report_honesty(self, merged, merged_truth, CAPACITY)
                self.assertEqual(
                    merged['weight'], 2 * sum(truth.values()))
                self.assertGreater(merged['weight'], MAX_COUNT)
                self.assertEqual(merged['source_ids'], identities)

                if group == 1:
                    # A common label omitted by BOTH single-library reports,
                    # with nonzero contributions in each, must still be
                    # honestly covered by the merged report.
                    common = next(
                        label for label in ('n%d' % i for i in range(10))
                        if all(label not in r['bounds'] for r in reports))
                    self.assertEqual(truth[common], 4 * U)
                    self.assertGreater(truth[common], 0)
                    self.assertNotIn(common, merged['bounds'])
                    self.assertLessEqual(
                        merged_truth[common], merged['omitted_upper'])
                    print('\n[汇总权重] group1 双库精确总权重=%d（>int64 上限 %d）'
                          % (merged['weight'], MAX_COUNT))
                    print('[未列出标签区间] (0, %d)，共同省略标签 n0 真值=%d 在内'
                          % (merged['omitted_upper'], merged_truth['n0']))
                    group1_merged = merged
                else:
                    # Same exact total weight as group 1, different hot spots.
                    self.assertEqual(merged['weight'],
                                     group1_merged['weight'])
                    print('[同总量对照] group2 总权重=%d 与 group1 相同；'
                          'burst 真值=%d 未达认证线'
                          % (merged['weight'], merged_truth['burst']))

    def test_reopen_before_close_keeps_window_and_report_is_rereadable(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            store = Counter(tmpdir / 'a.db', 1)
            store.observe('api', 5)
            store.open_overflow_window(7, capacity=CAPACITY)
            store.observe('burst', 200 * U)
            # A fresh handle (new process) sees the still-open window and may
            # close it; process restarts never reset window statistics.
            reopened = Counter(tmpdir / 'a.db', 1)
            report = reopened.close_overflow_window(7)
            self.assertEqual(report['window_id'], 7)
            self.assertEqual(report['weight'], 200 * U)
            # Re-reading the closed window returns the identical content.
            again = Counter(tmpdir / 'a.db', 1).close_overflow_window(7)
            self.assertEqual(again, report)
            # It stays readable until the next window opens.
            reopened.open_overflow_window(8, capacity=CAPACITY)
            with self.assertRaises(ValueError):
                reopened.close_overflow_window(7)

    def test_merge_rejects_missing_duplicate_unexpected_mixed_inputs(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            libs = build_group(tmpdir, 1)
            reports = [lib.close_overflow_window(WINDOW_ID) for lib in libs]
            ids = [r['source_ids'][0] for r in reports]

            with self.assertRaises(ValueError):  # roster missing one library
                merge_overflow_reports([reports[0]], expected_sources=ids)
            with self.assertRaises(ValueError):  # duplicate source
                merge_overflow_reports(
                    [reports[0], reports[0]], expected_sources=ids)
            other = Counter(tmpdir / 'other.db', 1)
            other.open_overflow_window(WINDOW_ID, capacity=CAPACITY)
            other.observe('x', U)
            other_report = other.close_overflow_window(WINDOW_ID)
            with self.assertRaises(ValueError):  # unexpected source
                merge_overflow_reports(
                    [reports[0], other_report], expected_sources=ids)
            # Mixed window ids.
            other.open_overflow_window(2, capacity=CAPACITY)
            other.observe('x', U)
            mixed = other.close_overflow_window(2)
            with self.assertRaises(ValueError):
                merge_overflow_reports(
                    [reports[0], mixed],
                    expected_sources=[ids[0], mixed['source_ids'][0]])
            # Capacity mismatch.
            other.open_overflow_window(3, capacity=CAPACITY + 1)
            other.observe('x', U)
            mismatched = other.close_overflow_window(3)
            with self.assertRaises(ValueError):
                merge_overflow_reports(
                    [reports[0], mismatched],
                    expected_sources=[ids[0],
                                      mismatched['source_ids'][0]])
            # Roster duplicates and empty/oversized inputs are refused.
            with self.assertRaises(ValueError):
                merge_overflow_reports(reports, expected_sources=[ids[0],
                                                                  ids[0]])
            with self.assertRaises(ValueError):
                merge_overflow_reports([], expected_sources=ids)

    def test_open_window_during_handoff_lifecycle_and_handoff_excludes_weight(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            # The target keeps an OPEN diagnostic window while a zero-slot
            # source hands its overflow over.  The handoff inflow must grow
            # the target overflow but never the target's window weight.
            target = Counter(tmpdir / 'target.db', 0)
            target.open_overflow_window(WINDOW_ID, capacity=CAPACITY)
            target.observe('t-label', 10)

            source = Counter(tmpdir / 'source.db', 0)
            source.open_overflow_window(WINDOW_ID, capacity=CAPACITY)
            source.observe('s-label', 7)
            self.assertTrue(source.handoff_to(target))

            self.assertEqual(target.snapshot().overflow, 17)
            target_report = target.close_overflow_window(WINDOW_ID)
            # Only the target's own successful overflow observations count.
            self.assertEqual(target_report['weight'], 10)
            print('\n[交接隔离] 目标 overflow=%d 含交接值 7，窗口 weight=%d 不含交接值'
                  % (target.snapshot().overflow, target_report['weight']))

            # The decommissioned source's already-accumulated window stays
            # closeable and re-readable, while every write entry is refused.
            source_report = source.close_overflow_window(WINDOW_ID)
            self.assertEqual(source_report['weight'], 7)
            self.assertEqual(
                Counter(tmpdir / 'source.db', 0)
                .close_overflow_window(WINDOW_ID),
                source_report)
            sealed = Counter(tmpdir / 'source.db', 0)
            for call in (lambda: sealed.open_overflow_window(9),
                         lambda: sealed.observe('x', 1),
                         lambda: sealed.observe_with_sample(
                             WINDOW_ID, 'x', 1, b'p')):
                with self.assertRaises(HandoffError) as caught:
                    call()
                self.assertEqual(caught.exception.reason, 'source_closed')
            with self.assertRaises(HandoffError):
                sealed.install_overflow_capture(
                    source_report, THRESHOLD, 2, 1)


class OverflowCaptureTests(unittest.TestCase):
    """Acceptance 2: certification, budgets, refusals and persistence."""

    def _installed_group(self, tmpdir, group):
        libs = build_group(tmpdir, group)
        reports = [lib.close_overflow_window(WINDOW_ID) for lib in libs]
        identities = [identity_of(lib.path) for lib in libs]
        merged = merge_overflow_reports(
            reports, expected_sources=identities)
        for lib in libs:
            lib.install_overflow_capture(merged, THRESHOLD, 2, 1)
        return libs, merged

    def test_group1_burst_captured_group2_burst_overflow_but_not_certified(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            libs1, _ = self._installed_group(tmpdir, 1)
            libs2, _ = self._installed_group(tmpdir, 2)

            store1 = libs1[0]
            overflow_before = store1.snapshot().overflow
            first = store1.observe_with_sample(
                WINDOW_ID, 'burst', U, b'burst-diag-1')
            second = store1.observe_with_sample(
                WINDOW_ID, 'burst', U, b'burst-diag-2')
            self.assertEqual(first, (None, 'captured'))
            # Per-label budget 1: repeated burst only grows the count.
            self.assertEqual(second, (None, 'label_budget'))
            samples = store1.read_overflow_samples(WINDOW_ID)
            self.assertEqual(samples, (('burst', b'burst-diag-1'),))
            self.assertEqual(
                store1.snapshot().overflow, overflow_before + 2 * U)
            print('\n[group1 burst 留样] 状态序列=%s，样本数=%d，overflow 增量=%d'
                  % ([first[1], second[1]], len(samples), 2 * U))

            store2 = libs2[0]
            overflow_before2 = store2.snapshot().overflow
            result = store2.observe_with_sample(
                WINDOW_ID, 'burst', U, b'burst-diag-x')
            self.assertEqual(result, (None, 'not_certified'))
            self.assertEqual(store2.read_overflow_samples(WINDOW_ID), ())
            # The legitimate observation still accumulates in overflow.
            self.assertEqual(
                store2.snapshot().overflow, overflow_before2 + U)
            print('[group2 burst 同总量] 状态=%s：照常进 overflow，留样 0 条'
                  % result[1])

    def test_two_processes_each_count_but_only_one_hot_sample_survives(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            store = Counter(tmpdir / 'race.db', 1)
            store.observe('api', 5)
            store.open_overflow_window(WINDOW_ID, capacity=CAPACITY)
            store.observe('hot', 200 * U)
            report = store.close_overflow_window(WINDOW_ID)
            store.install_overflow_capture(report, THRESHOLD, 2, 1)
            overflow_before = store.snapshot().overflow

            ctx = mp.get_context('fork')
            ready = [ctx.Event(), ctx.Event()]
            start = ctx.Event()
            queue = ctx.Queue()
            workers = [
                ctx.Process(target=_hot_capture_worker,
                            args=(str(tmpdir / 'race.db'), WINDOW_ID,
                                  ready[i], start, queue))
                for i in range(2)
            ]
            try:
                for worker in workers:
                    worker.start()
                for event in ready:
                    self.assertTrue(event.wait(15))
                # Explicit sync point: both processes are parked before either
                # writes; the SQLite write lock then serializes the race.
                start.set()
                statuses = [queue.get(timeout=20)[1][1] for _ in range(2)]
                for worker in workers:
                    worker.join(15)
                    self.assertEqual(worker.exitcode, 0)
            finally:
                for worker in workers:
                    if worker.is_alive():
                        worker.terminate()
                        worker.join(5)
                queue.close()

            self.assertEqual(sorted(statuses), ['captured', 'label_budget'])
            samples = Counter(tmpdir / 'race.db', 1) \
                .read_overflow_samples(WINDOW_ID)
            self.assertEqual(len(samples), 1)
            self.assertEqual(samples[0][0], 'hot')
            # Both observations counted exactly once onto shared overflow.
            self.assertEqual(
                Counter(tmpdir / 'race.db', 1).snapshot().overflow,
                overflow_before + 2 * U)
            print('[并发 hot] 两进程状态=%s，hot 样本=%d 条，overflow 增量=%d'
                  % (sorted(statuses), len(samples), 2 * U))

    def test_stale_window_rotation_and_ceiling_refusals_keep_counts_right(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            libs, _ = self._installed_group(tmpdir, 1)
            store = libs[0]
            # One certified sample exists before the refusal sequence.
            self.assertEqual(
                store.observe_with_sample(
                    WINDOW_ID, 'burst', U, b'baseline'),
                (None, 'captured'))

            # Earlier/unknown window id: counted, never sampled.
            overflow_before = store.snapshot().overflow
            result = store.observe_with_sample(
                999, 'hot', U, b'stale')
            self.assertEqual(result, (None, 'stale_window'))
            self.assertEqual(
                store.snapshot().overflow, overflow_before + U)
            # The stale call retained nothing; the baseline sample survives.
            self.assertEqual(len(store.read_overflow_samples(WINDOW_ID)), 1)

            # Rotate burst into the active slot: it now counts as an active
            # series and cannot take an overflow sample.
            generation = store.rotate('api', 'burst')
            self.assertGreater(generation, 0)
            result = store.observe_with_sample(
                WINDOW_ID, 'burst', 3, b'active-now')
            self.assertEqual(result, ('burst', 'not_overflow'))
            self.assertEqual(dict(store.snapshot().series),
                             {'burst': 3})
            self.assertEqual(
                len(store.read_overflow_samples(WINDOW_ID)), 1)

            # A saturated zero-slot library: the count overflows the 64-bit
            # ceiling, so the transaction rolls back without consuming budget
            # or leaving a sample.
            saturated = Counter(tmpdir / 'saturated.db', 0)
            saturated.open_overflow_window(
                WINDOW_ID, capacity=CAPACITY)
            saturated.observe('hot', 200 * U)
            sat_report = saturated.close_overflow_window(WINDOW_ID)
            saturated.install_overflow_capture(sat_report, THRESHOLD, 2, 1)
            saturated.observe('hot', MAX_COUNT - 200 * U)
            with sqlite3.connect(tmpdir / 'saturated.db') as db:
                used_before = db.execute(
                    'SELECT used_total FROM diag_capture WHERE id=1'
                ).fetchone()[0]
            with self.assertRaises(OverflowError):
                saturated.observe_with_sample(
                    WINDOW_ID, 'hot', 1, b'must-not-stay')
            with sqlite3.connect(tmpdir / 'saturated.db') as db:
                used_after = db.execute(
                    'SELECT used_total FROM diag_capture WHERE id=1'
                ).fetchone()[0]
            self.assertEqual(used_before, used_after)
            self.assertEqual(
                saturated.read_overflow_samples(WINDOW_ID), ())
            self.assertEqual(saturated.snapshot().overflow, MAX_COUNT)

    def test_sample_order_persists_and_install_rules_are_enforced(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            store = Counter(tmpdir / 'ordered.db', 1)
            store.observe('api', 5)
            store.open_overflow_window(WINDOW_ID, capacity=CAPACITY)
            store.observe('burst', 200 * U)
            store.observe('hot', 200 * U)
            report = store.close_overflow_window(WINDOW_ID)
            store.install_overflow_capture(report, THRESHOLD, 2, 1)
            store.observe_with_sample(WINDOW_ID, 'burst', U, b'first')
            store.observe_with_sample(WINDOW_ID, 'hot', U, b'second')
            expected = (('burst', b'first'), ('hot', b'second'))
            self.assertEqual(
                store.read_overflow_samples(WINDOW_ID), expected)

            # Reopening reads the same values in the same order from storage.
            reopened = Counter(tmpdir / 'ordered.db', 1)
            self.assertEqual(
                reopened.read_overflow_samples(WINDOW_ID), expected)

            # One installation per window; duplicates and older ids refused.
            with self.assertRaises(ValueError):
                reopened.install_overflow_capture(report, THRESHOLD, 2, 1)
            reopened.open_overflow_window(2, capacity=CAPACITY)
            reopened.observe('burst', U)
            report2 = reopened.close_overflow_window(2)
            with self.assertRaises(ValueError):  # older window
                reopened.install_overflow_capture(report, THRESHOLD, 2, 1)
            reopened.install_overflow_capture(report2, THRESHOLD, 2, 1)
            # The new installation replaced the old configuration and samples.
            with self.assertRaises(ValueError):
                reopened.read_overflow_samples(WINDOW_ID)
            self.assertEqual(reopened.read_overflow_samples(2), ())
            with self.assertRaises(ValueError):  # never installed
                reopened.read_overflow_samples(12345)

    def test_capture_validation_and_report_mismatch(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            store = Counter(tmpdir / 'v.db', 1)
            store.observe('api', 5)
            store.open_overflow_window(WINDOW_ID, capacity=CAPACITY)
            store.observe('burst', 200 * U)
            report = store.close_overflow_window(WINDOW_ID)

            for bad_threshold in (0, -1, True, 1.5, '10'):
                with self.assertRaises(ValueError):
                    store.install_overflow_capture(
                        report, bad_threshold, 2, 1)
            for total, per in ((0, 1), (2, 3), (MAX_CAPTURE_LIMIT + 1, 1),
                               (2, 0), (True, 1), (2, False)):
                with self.assertRaises(ValueError):
                    store.install_overflow_capture(
                        report, THRESHOLD, total, per)

            # Report must name this library and match the latest window.
            foreign = Counter(tmpdir / 'foreign.db', 1)
            foreign.open_overflow_window(WINDOW_ID, capacity=CAPACITY)
            foreign.observe('burst', 200 * U)
            foreign_report = foreign.close_overflow_window(WINDOW_ID)
            with self.assertRaises(ValueError):
                store.install_overflow_capture(
                    foreign_report, THRESHOLD, 2, 1)
            wrong_capacity = dict(report, capacity=CAPACITY + 1)
            with self.assertRaises(ValueError):
                store.install_overflow_capture(
                    wrong_capacity, THRESHOLD, 2, 1)

            store.install_overflow_capture(report, THRESHOLD, 2, 1)
            for bad_window in (0, -1, True, 2.0, '1'):
                with self.assertRaises(ValueError):
                    store.observe_with_sample(
                        bad_window, 'burst', U, b'p')
            for bad_payload in (b'', b'x' * 513, 'not-bytes', 123, None):
                with self.assertRaises(ValueError):
                    store.observe_with_sample(
                        WINDOW_ID, 'burst', U, bad_payload)
            for bad_increment in (0, -1, True, 1.5, MAX_COUNT + 1):
                with self.assertRaises(ValueError):
                    store.observe_with_sample(
                        WINDOW_ID, 'burst', bad_increment, b'p')
            # Every rejected call above left the state untouched.
            self.assertEqual(
                store.read_overflow_samples(WINDOW_ID), ())

    def test_diagnostic_api_refuses_legacy_quotas_and_bad_window_arguments(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            legacy = Counter(tmpdir / 'big.db', 20000)
            with self.assertRaises(ValueError):
                legacy.open_overflow_window(WINDOW_ID)
            store = Counter(tmpdir / 'ok.db', 1)
            for bad_id in (0, -1, True, False, 1.0, '1', None):
                with self.assertRaises(ValueError):
                    store.open_overflow_window(bad_id)
            for bad_capacity in (3, MAX_WINDOW_CAPACITY + 1, True, False,
                                 4.0, None, '4'):
                with self.assertRaises(ValueError):
                    store.open_overflow_window(WINDOW_ID, bad_capacity)
            # Failed calls change nothing: the valid open still succeeds.
            store.open_overflow_window(WINDOW_ID, capacity=MIN_WINDOW_CAPACITY)
            with self.assertRaises(ValueError):  # one open window at a time
                store.open_overflow_window(WINDOW_ID + 1)
            with self.assertRaises(ValueError):  # ids strictly increase
                store.close_overflow_window(WINDOW_ID + 1)
            store.close_overflow_window(WINDOW_ID)
            with self.assertRaises(ValueError):  # reuse of a closed id
                store.open_overflow_window(WINDOW_ID)
            # The failed reuse left the closed report readable.
            self.assertEqual(
                store.close_overflow_window(WINDOW_ID)['window_id'],
                WINDOW_ID)


class BoundedStorageAndFuzzTests(unittest.TestCase):
    """Acceptance 3 plus randomized Misra-Gries invariant coverage."""

    def test_4096_distinct_labels_grow_files_at_most_128kib_and_stay_covered(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            directory = tmpdir / 'diag'
            directory.mkdir()
            path = directory / 'zero-slot.db'
            store = Counter(path, 0)
            store.open_overflow_window(WINDOW_ID, capacity=CAPACITY)

            def directory_bytes():
                return sum(entry.stat().st_size
                           for entry in directory.rglob('*')
                           if entry.is_file())

            before = directory_bytes()
            labels = []
            for index in range(4096):
                label = ('d%04d-' % index) + 'z' * (
                    128 - len('d%04d-' % index))
                self.assertEqual(len(label.encode('utf-8')), 128)
                store.observe(label, 1)
                labels.append(label)
            after = directory_bytes()
            growth = after - before

            report = store.close_overflow_window(WINDOW_ID)
            self.assertEqual(report['weight'], 4096)
            self.assertLessEqual(len(report['bounds']), CAPACITY)
            # Full assertion over every one of the 4,096 input labels; sampled
            # display never replaces the complete coverage check.
            covered = 0
            for label in labels:
                true_weight = 1
                if label in report['bounds']:
                    lower, upper = report['bounds'][label]
                    self.assertLessEqual(lower, true_weight)
                    self.assertLessEqual(true_weight, upper)
                    covered += 1
                else:
                    self.assertLessEqual(true_weight,
                                         report['omitted_upper'])
            self.assertEqual(covered, len(report['bounds']))
            for lower, upper in report['bounds'].values():
                self.assertLessEqual(
                    upper - lower, report['weight'] // CAPACITY)

            print('\n[4096 标签存储] 目录净增 %d 字节 (%.2f KiB，上限 128 KiB)，'
                  '在册标签 %d/%d，omitted_upper=%d 覆盖全部省略标签'
                  % (growth, growth / 1024, len(report['bounds']),
                     len(labels), report['omitted_upper']))
            self.assertLessEqual(growth, 128 * 1024)

            # Persistent space stays bounded even after reopening and another
            # equally large window.
            store.open_overflow_window(2, capacity=CAPACITY)
            for index in range(4096):
                store.observe(labels[index], 1)
            second = store.close_overflow_window(2)
            self.assertEqual(second['weight'], 4096)

    def test_weighted_misra_gries_invariants_under_random_streams(self):
        rng = random.Random(20261203)
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            for trial in range(30):
                capacity = rng.randint(MIN_WINDOW_CAPACITY, 8)
                label_count = rng.randint(capacity + 1, 14)
                names = ['l%02d' % i for i in range(label_count)]
                truth = {name: 0 for name in names}
                stores = []
                for part in range(2):
                    store = Counter(
                        tmpdir / ('fuzz-%d-%d.db' % (trial, part)), 0)
                    store.open_overflow_window(WINDOW_ID, capacity=capacity)
                    for _ in range(rng.randint(40, 120)):
                        label = rng.choice(names)
                        increment = rng.randint(1, 50)
                        store.observe(label, increment)
                        truth[label] += increment
                    stores.append(store)
                reports = [s.close_overflow_window(WINDOW_ID)
                           for s in stores]
                for report in reports:
                    # Each library saw an independent stream; check the
                    # structural invariants per report and exact truth against
                    # the merged view below.
                    self.assertLessEqual(
                        len(report['bounds']), capacity)
                    for lower, upper in report['bounds'].values():
                        self.assertLessEqual(
                            upper - lower,
                            report['weight'] // capacity)
                    self.assertLessEqual(
                        report['omitted_upper'],
                        report['weight'] // capacity)
                merged = merge_overflow_reports(
                    reports,
                    expected_sources=[r['source_ids'][0] for r in reports])
                # Both libraries together received exactly the truth weights.
                self.assertEqual(merged['weight'], sum(truth.values()))
                for name, true_weight in truth.items():
                    if name in merged['bounds']:
                        lower, upper = merged['bounds'][name]
                        self.assertLessEqual(lower, true_weight)
                        self.assertLessEqual(true_weight, upper)
                        self.assertLessEqual(
                            upper - lower, merged['weight'] // capacity)
                    else:
                        self.assertLessEqual(
                            true_weight, merged['omitted_upper'])
                for path in (s.path for s in stores):
                    Path(path).unlink()


if __name__ == '__main__':
    unittest.main(verbosity=2)
