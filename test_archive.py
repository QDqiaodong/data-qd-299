"""Contract and acceptance tests for the cross-node MetricArchive.

Mirrors the task acceptance:

1. Real Counter frames for ``edge``/``worker`` at ticks 10..13 with rotation
   and re-admission; out-of-order gap, truncated page stream, cross-process
   exit mid-import, complete late fill with re-paging replay, cross-threshold
   status flips, right-side regression rejection, frame-id gap unknown,
   >int64 summed precision and retention eviction at tick 74.
2. Single-source 32-tick / 4,096-row resource probe: cumulative directory
   growth after the two-frame warm-up stays <= 1 MiB and the measured late
   frame ingest and the post-fill query each stay within a 512 KiB
   tracemalloc peak-net budget with pages generated on demand.
"""

import gc
import multiprocessing as mp
import os
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from cardinality import (
    MAX_COUNT,
    ArchiveError,
    Counter,
    MetricArchive,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def scrape_capture(counter):
    """Scrape one complete frame and return (frame_id, overflow, pages).

    ``pages`` is the exact list of ``(rows, next_after)`` pages the collector
    read; the frame is acknowledged so the Counter releases its detail.
    """
    frame_id, overflow = counter.begin_scrape()
    pages = []
    cursor = None
    while True:
        rows, next_after = counter.read_scrape(
            frame_id, after=cursor, limit=64)
        pages.append((rows, next_after))
        if next_after is None:
            break
        cursor = next_after
    assert counter.ack_scrape(frame_id)
    return frame_id, overflow, pages


def all_rows(pages):
    return [row for page_rows, _cursor in pages for row in page_rows]


def pages_from_rows(rows, page_size=64):
    """Regroup ordered rows into protocol-valid pages with exact cursors."""
    pages = []
    rows = tuple(rows)
    if not rows:
        return [((), None)]
    for start in range(0, len(rows), page_size):
        chunk = tuple(rows[start:start + page_size])
        final = start + page_size >= len(rows)
        pages.append((chunk, None if final else chunk[-1][0]))
    return pages


def dir_bytes(directory):
    return sum(p.stat().st_size
               for p in Path(directory).rglob('*') if p.is_file())


def peak_net(call):
    """Return (peak_net_bytes, result) measured like the existing probes."""
    gc.collect()
    tracemalloc.start(25)
    try:
        baseline_current, _ = tracemalloc.get_traced_memory()
        result = call()
        _current, peak = tracemalloc.get_traced_memory()
        return max(0, peak - baseline_current), result
    finally:
        tracemalloc.stop()


# ---------------------------------------------------------------------------
# Cross-process worker (module level so fork children reach it).
# ---------------------------------------------------------------------------

def _truncated_page_exit_worker(archive_path, sources, rows, ready):
    """Consume one valid non-final page, then die while asking for page 2."""
    archive = MetricArchive(archive_path, sources=tuple(sources))
    first_page = (tuple(rows[:1]), rows[0][0])

    def pages():
        yield first_page          # the non-final page is consumed by ingest
        ready.set()               # parent: the page was consumed
        os._exit(42)              # die before the frame can commit

    try:
        archive.ingest('worker', 11, 2, 0, pages())
    except BaseException:
        os._exit(7)
    os._exit(0)


# ---------------------------------------------------------------------------
# Acceptance 1: the full edge/worker story.
# ---------------------------------------------------------------------------

class AcceptanceOneTests(unittest.TestCase):

    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.edge_db = self.tmp / 'edge.db'
        self.worker_db = self.tmp / 'worker.db'
        self.arch_path = self.tmp / 'archive.db'
        self.edge = Counter(self.edge_db, 2)
        self.worker = Counter(self.worker_db, 1)
        self.archive = MetricArchive(
            self.arch_path, sources=('edge', 'worker'))

        # ---- edge node: ticks 10..13 ------------------------------------
        self.edge.observe('front', 2)
        self.edge.observe('api', 5)
        self.e10 = scrape_capture(self.edge)          # frame id 1, api=5
        self.edge.observe('api', 3)                   # old api 5 -> 8
        self.edge.rotate('api', 'worker')             # retire old api @8
        self.edge.observe('worker', 4)                # middle gen @4
        self.edge.rotate('worker', 'api')             # retire middle @4
        self.edge.observe('api', 7)                   # new api gen = 7
        self.e11 = scrape_capture(self.edge)          # frame id 2
        self.edge.observe('api', 1)                   # new api 7 -> 8
        self.e12 = scrape_capture(self.edge)          # frame id 3
        self.e13 = scrape_capture(self.edge)          # frame id 4, unchanged

        # ---- worker node: api 1, 5, 14, 14 ------------------------------
        self.worker.observe('api', 1)
        self.w10 = scrape_capture(self.worker)       # fid 1, api=1
        self.worker.observe('api', 4)                 # 1 -> 5
        self.w11 = scrape_capture(self.worker)       # fid 2, api=5 (gap)
        self.worker.observe('api', 9)                 # 5 -> 14
        self.w12 = scrape_capture(self.worker)       # fid 3, api=14
        self.w13 = scrape_capture(self.worker)       # fid 4, api=14

    def tearDown(self):
        self._tmp.cleanup()

    def _feed(self, source, tick, captured, pages=None):
        frame_id, overflow, captured_pages = captured
        feed_pages = captured_pages if pages is None else pages
        return self.archive.ingest(
            source, tick, frame_id, overflow, iter(feed_pages))

    def test_gap_judgement_truncation_crash_fill_and_expiry(self):
        # Submit everything except worker's tick-11 frame.
        self.assertTrue(self._feed('edge', 10, self.e10))
        self.assertTrue(self._feed('edge', 11, self.e11))
        self.assertTrue(self._feed('edge', 12, self.e12))
        self.assertTrue(self._feed('edge', 13, self.e13))
        self.assertTrue(self._feed('worker', 10, self.w10))
        self.assertTrue(self._feed('worker', 12, self.w12))
        self.assertTrue(self._feed('worker', 13, self.w13))

        status, intervals = self.archive.check(
            'api', 10, 12, threshold=10, consecutive=2)
        self.assertEqual(status, 'unknown')
        self.assertEqual(intervals, (
            (11, 10, ('worker',)),
            (12, 1, ('worker',)),
        ))

        # Interval 10->11 already proves reach even though worker is missing.
        status, intervals = self.archive.check(
            'api', 10, 11, threshold=10, consecutive=1)
        self.assertEqual(status, 'breach')
        self.assertEqual(intervals, ((11, 10, ('worker',)),))

        # 11->13: interval ending 13 is deterministically below threshold.
        status, intervals = self.archive.check(
            'api', 11, 13, threshold=10, consecutive=2)
        self.assertEqual(status, 'clear')
        self.assertEqual(intervals, (
            (12, 1, ('worker',)),
            (13, 0, ()),
        ))

        # ---- truncated gap frame ends on a non-final page ----------------
        w11_rows = all_rows(self.w11[2])
        self.assertEqual(len(w11_rows), 1)
        gen0 = w11_rows[0][0]

        def truncated_pages():
            yield ((w11_rows[0],), gen0)   # valid non-final page, then EOF

        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest(
                'worker', 11, self.w11[0], self.w11[1], truncated_pages())
        self.assertEqual(caught.exception.reason, 'incomplete_frame')
        self.assertIsInstance(caught.exception.reason, str)

        # The failed import left no evidence: the old gap result stands.
        status, intervals = self.archive.check(
            'api', 10, 12, threshold=10, consecutive=2)
        self.assertEqual(status, 'unknown')
        self.assertEqual(intervals[0], (11, 10, ('worker',)))

        # ---- independent process consumes a non-final page then exits ----
        ctx = mp.get_context('fork')
        ready = ctx.Event()
        child = ctx.Process(
            target=_truncated_page_exit_worker,
            args=(str(self.arch_path), ('edge', 'worker'),
                  w11_rows, ready))
        child.start()
        self.assertTrue(ready.wait(20), 'child never consumed the page')
        child.join(20)
        if child.is_alive():
            child.kill()
            child.join(10)
        self.assertEqual(child.exitcode, 42,
                         'child should exit(42) after consuming page 1')

        reopened = MetricArchive(
            self.arch_path, sources=('worker', 'edge'))  # reversed order
        status, intervals = reopened.check(
            'api', 10, 12, threshold=10, consecutive=2)
        self.assertEqual(status, 'unknown')
        self.assertEqual(intervals, (
            (11, 10, ('worker',)),
            (12, 1, ('worker',)),
        ))

        # ---- complete late fill, fed with a fresh paging -----------------
        repaged = pages_from_rows(w11_rows, page_size=2)
        self.assertTrue(reopened.ingest(
            'worker', 11, self.w11[0], self.w11[1], iter(repaged)))

        # Same frame replayed with the collector's original paging -> False.
        self.assertFalse(reopened.ingest(
            'worker', 11, self.w11[0], self.w11[1], iter(self.w11[2])))
        # ... and with yet another page grouping -> still False, no side effect.
        self.assertFalse(reopened.ingest(
            'worker', 11, self.w11[0], self.w11[1],
            iter(pages_from_rows(w11_rows, page_size=1))))

        status, intervals = reopened.check(
            'api', 10, 12, threshold=10, consecutive=2)
        self.assertEqual(intervals, (
            (11, 14, ()),
            (12, 10, ()),
        ))
        self.assertEqual(status, 'breach')
        status, _ = reopened.check(
            'api', 10, 12, threshold=11, consecutive=2)
        self.assertEqual(status, 'clear')

        # The archive handle in this process sees the committed fill too.
        status, intervals = self.archive.check(
            'api', 10, 12, threshold=10, consecutive=2)
        self.assertEqual(status, 'breach')
        self.assertEqual(intervals[0][2], ())

        # ---- advance the retention frontier to 74 ------------------------
        window = self.archive.advance(74)
        self.assertEqual(window, (11, 74))
        with self.assertRaises(ArchiveError) as caught:
            self.archive.check('api', 10, 12, threshold=10, consecutive=2)
        self.assertEqual(caught.exception.reason, 'expired')
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest(
                'edge', 10, 999, 0, iter([((), None)]))
        self.assertEqual(caught.exception.reason, 'expired')
        # tick 11..12 evidence survives and is still judgement-ready.
        status, intervals = self.archive.check(
            'api', 11, 12, threshold=10, consecutive=1)
        self.assertEqual(status, 'breach')
        self.assertEqual(intervals, ((12, 10, ()),))

        # Reopen keeps the committed frontier and the eviction.
        again = MetricArchive(self.arch_path, sources=('edge', 'worker'))
        with self.assertRaises(ArchiveError) as caught:
            again.check('api', 10, 11, threshold=1, consecutive=1)
        self.assertEqual(caught.exception.reason, 'expired')
        status, intervals = again.check(
            'api', 11, 13, threshold=10, consecutive=2)
        self.assertEqual(status, 'clear')


class AdjacentBoundaryConflictTests(unittest.TestCase):
    """Right-side regression rejects a gap fill; id gaps stay unknown."""

    def test_right_boundary_regression_rejects_gap_fill_both_sides_absent(self):
        with TemporaryDirectory() as tmp:
            archive = MetricArchive(Path(tmp) / 'a.db', sources=('s',))
            # tick 10 / fid 1: api gen 1 = 5
            archive.ingest('s', 10, 1, 0, iter(pages_from_rows(
                [(1, 'api', 5, 'active')])))
            # tick 12 / fid 3: api gen 1 = 7 (would regress vs a tick-11 @10)
            archive.ingest('s', 12, 3, 0, iter(pages_from_rows(
                [(1, 'api', 7, 'active')])))
            # Fill tick 11 / fid 2: left boundary 10->11 is legal (5 -> 10),
            # right boundary 11->12 contradicts (10 -> 7 regression).
            with self.assertRaises(ArchiveError) as caught:
                archive.ingest('s', 11, 2, 0, iter(pages_from_rows(
                    [(1, 'api', 10, 'active')])))
            self.assertEqual(caught.exception.reason, 'frame_conflict')

            # The rejected fill is gone: both intervals still lack tick 11.
            status, intervals = archive.check(
                'api', 10, 12, threshold=1, consecutive=2)
            self.assertEqual(status, 'unknown')
            self.assertEqual(intervals, (
                (11, 0, ('s',)),
                (12, 0, ('s',)),
            ))

            # With a non-regressing right neighbor the same gap fill commits.
            archive2 = MetricArchive(Path(tmp) / 'a2.db', sources=('s',))
            archive2.ingest('s', 10, 1, 0, iter(pages_from_rows(
                [(1, 'api', 5, 'active')])))
            archive2.ingest('s', 12, 3, 0, iter(pages_from_rows(
                [(1, 'api', 11, 'active')])))
            self.assertTrue(archive2.ingest('s', 11, 2, 0, iter(
                pages_from_rows([(1, 'api', 10, 'active')]))))
            status, intervals = archive2.check(
                'api', 10, 12, threshold=1, consecutive=2)
            self.assertEqual(status, 'breach')
            self.assertEqual(intervals, (
                (11, 5, ()),   # 10 - 5
                (12, 1, ()),   # 11 - 10
            ))

    def test_physical_frame_id_gap_stays_unknown(self):
        with TemporaryDirectory() as tmp:
            archive = MetricArchive(Path(tmp) / 'b.db', sources=('s',))
            archive.ingest('s', 10, 1, 0, iter(pages_from_rows(
                [(1, 'api', 1, 'active')])))
            # Both logical points present but frame ids jump 1 -> 3.
            archive.ingest('s', 11, 3, 0, iter(pages_from_rows(
                [(1, 'api', 5, 'active')])))
            status, intervals = archive.check(
                'api', 10, 11, threshold=1, consecutive=1)
            self.assertEqual(status, 'unknown')
            self.assertEqual(intervals, ((11, 0, ('s',)),))

    def test_consecutive_ids_across_missing_coordinate_skip_chain(self):
        # Ticks 10 and 12 are two coordinates apart but carry consecutive
        # frame ids; the content chain is only required for adjacent
        # coordinates, so unrelated generations are accepted and every
        # interval in 10..12 still lacks the missing tick 11.
        with TemporaryDirectory() as tmp:
            archive = MetricArchive(Path(tmp) / 'gapcoord.db', sources=('s',))
            self.assertTrue(archive.ingest(
                's', 10, 1, 0, iter(pages_from_rows(
                    [(1, 'api', 5, 'active')]))))
            self.assertTrue(archive.ingest(
                's', 12, 2, 0, iter(pages_from_rows(
                    [(99, 'other', 0, 'active')]))))
            status, intervals = archive.check(
                'api', 10, 12, threshold=1, consecutive=2)
            self.assertEqual(status, 'unknown')
            self.assertEqual(intervals, (
                (11, 0, ('s',)),
                (12, 0, ('s',)),
            ))

    def test_two_sources_sum_exceeds_int64_exactly(self):
        with TemporaryDirectory() as tmp:
            archive = MetricArchive(
                Path(tmp) / 'c.db', sources=('a', 'b'))
            for source in ('a', 'b'):
                archive.ingest(source, 1, 1, 0, iter(pages_from_rows(
                    [(1, 'big', 0, 'active')])))
                archive.ingest(source, 2, 2, 0, iter(pages_from_rows(
                    [(1, 'big', MAX_COUNT, 'active')])))
            huge_threshold = 2 * MAX_COUNT
            status, intervals = archive.check(
                'big', 1, 2, threshold=huge_threshold, consecutive=1)
            self.assertEqual(status, 'breach')
            self.assertEqual(intervals,
                             ((2, 2 * MAX_COUNT, ()),))
            self.assertGreater(intervals[0][1], MAX_COUNT)
            # Thresholds up to 2**127-1 are accepted and judged exactly.
            status, _ = archive.check(
                'big', 1, 2, threshold=(1 << 127) - 1, consecutive=1)
            self.assertEqual(status, 'clear')


# ---------------------------------------------------------------------------
# Judgement logic and validation.
# ---------------------------------------------------------------------------

class CheckLogicTests(unittest.TestCase):

    def test_consecutive_windows_reach_below_unknown(self):
        with TemporaryDirectory() as tmp:
            archive = MetricArchive(Path(tmp) / 'j.db', sources=('s',))
            counts = {1: 0, 2: 10, 3: 10, 4: 20}
            for tick, count in counts.items():
                archive.ingest('s', tick, tick, 0, iter(pages_from_rows(
                    [(1, 'm', count, 'active')])))
            # intervals: t2 +10 reach@10; t3 +0 below; t4 +10 reach.
            status, intervals = archive.check(
                'm', 1, 4, threshold=10, consecutive=2)
            self.assertEqual(
                [iv[1] for iv in intervals], [10, 0, 10])
            self.assertEqual(status, 'clear')  # every len-2 window has t3 below
            status, _ = archive.check(
                'm', 1, 4, threshold=10, consecutive=1)
            self.assertEqual(status, 'breach')
            status, intervals = archive.check(
                'm', 1, 4, threshold=11, consecutive=2)
            self.assertEqual(status, 'clear')
            self.assertEqual([iv[2] for iv in intervals], [(), (), ()])

    def test_missing_names_sorted_by_utf8_bytes(self):
        with TemporaryDirectory() as tmp:
            archive = MetricArchive(
                Path(tmp) / 'u.db',
                sources=('节点', 'worker', 'edge'))
            status, intervals = archive.check(
                'api', 1, 2, threshold=1, consecutive=1)
            self.assertEqual(status, 'unknown')
            self.assertEqual(intervals[0][2], ('edge', 'worker', '节点'))

    def test_check_parameter_validation(self):
        with TemporaryDirectory() as tmp:
            archive = MetricArchive(Path(tmp) / 'v.db', sources=('s',))
            for bad_label in ('', 'x' * 129, 1, None):
                with self.assertRaises(ValueError):
                    archive.check(bad_label, 1, 2, threshold=1, consecutive=1)
            for bad_range in ((0, 2), (-1, 2), (True, 2), (1, 1),
                              (2, 1), (1, True), (1.0, 2)):
                with self.assertRaises(ValueError):
                    archive.check('api', *bad_range,
                                   threshold=1, consecutive=1)
            for bad_thr in (0, -1, True, False, 1.0, '1', 1 << 127):
                with self.assertRaises(ValueError):
                    archive.check('api', 1, 2,
                                  threshold=bad_thr, consecutive=1)
            for bad_consec in (0, -1, True, False, 2, 1.0):
                with self.assertRaises(ValueError):
                    archive.check('api', 1, 2,
                                  threshold=1, consecutive=bad_consec)

    def test_constructor_and_reopen_source_set_rules(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'cfg.db'
            for bad_sources in (
                    (), ('a',) * 2, tuple('n%d' % i for i in range(9)),
                    ('',), ('x' * 33,), (123,), 'edge'):
                with self.assertRaises(ValueError):
                    MetricArchive(path, sources=bad_sources)
            archive = MetricArchive(path, sources=('edge', 'worker'))
            archive.advance(5)
            # Same set, different order reopens.
            reopened = MetricArchive(path, sources=('worker', 'edge'))
            self.assertEqual(reopened.advance(5), (1, 5))
            # Different set is a ValueError.
            with self.assertRaises(ValueError):
                MetricArchive(path, sources=('edge', 'other'))
            with self.assertRaises(ValueError):
                MetricArchive(path, sources=('edge',))


# ---------------------------------------------------------------------------
# Ingest page protocol, conflicts and retention mechanics.
# ---------------------------------------------------------------------------

class IngestProtocolTests(unittest.TestCase):

    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.archive = MetricArchive(self.tmp / 'p.db', sources=('s',))

    def tearDown(self):
        self._tmp.cleanup()

    def _ingest_rows(self, rows, tick=1, fid=1, pages=None, **kw):
        if pages is None:
            pages = pages_from_rows(rows)
        return self.archive.ingest('s', tick, fid, 0, iter(pages), **kw)

    def test_basic_parameter_validation(self):
        with self.assertRaises(ValueError):
            self.archive.ingest('unknown', 1, 1, 0, iter([((), None)]))
        for bad_tick in (0, -1, True, False, 1.0, '1', None):
            with self.assertRaises(ValueError):
                self.archive.ingest('s', bad_tick, 1, 0, iter([((), None)]))
        for bad_fid in (0, -2, True, 1.5):
            with self.assertRaises(ValueError):
                self.archive.ingest('s', 1, bad_fid, 0, iter([((), None)]))
        for bad_ov in (-1, MAX_COUNT + 1, True, False, 1.0, '0'):
            with self.assertRaises(ValueError):
                self.archive.ingest('s', 1, 1, bad_ov, iter([((), None)]))
        with self.assertRaises(ValueError):
            self.archive.ingest('s', 1, 1, 0, None)

    def test_empty_and_single_empty_page_rules(self):
        self.assertTrue(self.archive.ingest(
            's', 1, 1, 0, iter([((), None)])))
        # An empty pages iterable never delivers the required end page.
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest('s', 2, 2, 0, iter([]))
        self.assertEqual(caught.exception.reason, 'incomplete_frame')

    def test_page_structure_violations_are_value_errors(self):
        row = (1, 'api', 1, 'active')
        # Non-final page empty but carrying a cursor.
        with self.assertRaises(ValueError):
            self.archive.ingest('s', 2, 2, 0, iter([((), 1)]))
        # Cursor not equal to the page's last generation.
        with self.assertRaises(ValueError):
            self.archive.ingest('s', 3, 3, 0, iter([
                ((row,), 99)]))
        # Empty final page after a real page.
        with self.assertRaises(ValueError):
            self.archive.ingest('s', 4, 4, 0, iter([
                ((row,), 1), ((), None)]))
        # Extra content after the cursor-None final page.
        with self.assertRaises(ValueError):
            self.archive.ingest('s', 5, 5, 0, iter([
                ((row,), None), ((row,), None)]))
        # More than 64 rows on one page.
        big_page = tuple((g, 'l%d' % g, 1, 'active')
                         for g in range(1, 66))
        with self.assertRaises(ValueError):
            self.archive.ingest('s', 6, 6, 0, iter([(big_page, 65)]))
        # Generations must be strictly increasing across pages.
        with self.assertRaises(ValueError):
            self.archive.ingest('s', 7, 7, 0, iter([
                (((1, 'a', 1, 'active'),), 1),
                (((1, 'b', 1, 'active'),), None)]))
        # Bad row fields.
        for bad_row in (
                (0, 'a', 1, 'active'),
                (True, 'a', 1, 'active'),
                (1, '', 1, 'active'),
                (1, 'x' * 129, 1, 'active'),
                (1, 'a', -1, 'active'),
                (1, 'a', True, 'active'),
                (1, 'a', MAX_COUNT + 1, 'active'),
                (1, 'a', 1, 'weird'),
                (1, 'a'),
                'not-a-row'):
            with self.assertRaises(ValueError):
                self.archive.ingest(
                    's', 8, 8, 0,
                    iter(pages_from_rows([bad_row] if not isinstance(
                        bad_row, str) else [(bad_row, 'a', 1, 'active')])))

    def test_row_caps_active_16384_retired_64(self):
        active_rows = [(g, 'l%05d' % g, 1, 'active')
                      for g in range(1, 16386)]
        with self.assertRaises(ValueError):
            self._ingest_rows(active_rows, tick=10, fid=10)
        # Failed import committed nothing.
        self.assertTrue(self._ingest_rows(
            [(1, 'ok', 1, 'active')], tick=10, fid=10))

        retired_rows = [(g, 'r%03d' % g, 0, 'retired')
                        for g in range(1, 66)]
        with self.assertRaises(ValueError):
            self._ingest_rows(retired_rows, tick=11, fid=11)

    def test_iterator_exception_propagates_unchanged(self):
        class IteratorBoom(RuntimeError):
            pass

        def pages():
            yield (((1, 'a', 1, 'active'),), 1)
            raise IteratorBoom('page generator exploded')

        with self.assertRaises(IteratorBoom):
            self.archive.ingest('s', 1, 1, 0, pages())
        # No partial frame: the position is free and a valid frame commits.
        self.assertTrue(self._ingest_rows(
            [(1, 'a', 1, 'active')], tick=1, fid=1))

    def test_same_position_conflicts_and_replay(self):
        rows_v1 = [(1, 'api', 5, 'active')]
        self.assertTrue(self._ingest_rows(rows_v1, tick=10, fid=10))
        # Identical content, identical id, different paging -> False.
        self.assertFalse(self.archive.ingest(
            's', 10, 10, 0,
            iter(pages_from_rows(rows_v1, page_size=1))))
        # Same position, different frame id -> frame_conflict.
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest(
                's', 10, 11, 0, iter(pages_from_rows(rows_v1)))
        self.assertEqual(caught.exception.reason, 'frame_conflict')
        # Same id/rows but different overflow -> conflict.
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest(
                's', 10, 10, 7, iter(pages_from_rows(rows_v1)))
        self.assertEqual(caught.exception.reason, 'frame_conflict')
        # Different row content -> conflict.
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest('s', 10, 10, 0, iter(pages_from_rows(
                [(1, 'api', 6, 'active')])))
        self.assertEqual(caught.exception.reason, 'frame_conflict')

    def test_frame_id_coordinate_ordering_and_evicted_high_water(self):
        # Ticks 1..5 arrive first with ids 1..5 and one stable generation;
        # then advance to 70: the window is [7, 70] and ticks 1..6 are
        # evicted (high-water frame id 5).
        for tick in range(1, 6):
            self.assertTrue(self._ingest_rows(
                [(1, 'l', tick, 'active')], tick=tick, fid=tick))
        self.assertEqual(self.archive.advance(70), (7, 70))
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest('s', 6, 6, 0, iter([((), None)]))
        self.assertEqual(caught.exception.reason, 'expired')
        # In-window tick 7 with a stale/reused id at or below evicted high.
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest('s', 7, 5, 0, iter([((), None)]))
        self.assertEqual(caught.exception.reason, 'frame_conflict')
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest('s', 7, 4, 0, iter([((), None)]))
        self.assertEqual(caught.exception.reason, 'frame_conflict')
        # A fresh id above the high-water commits (no retained predecessor).
        self.assertTrue(self._ingest_rows(
            [(1, 'l', 7, 'active')], tick=7, fid=6))
        # Ordering against the retained predecessor (id must be strictly larger).
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest('s', 8, 6, 0, iter([((), None)]))
        self.assertEqual(caught.exception.reason, 'frame_conflict')
        # Consecutive ids plus a chain-consistent stable generation commit.
        self.assertTrue(self._ingest_rows(
            [(1, 'l', 8, 'active')], tick=8, fid=7))
        # Future beyond the frontier.
        with self.assertRaises(ArchiveError) as caught:
            self.archive.ingest('s', 71, 8, 0, iter([((), None)]))
        self.assertEqual(caught.exception.reason, 'future')

    def test_advance_monotonic_and_idempotent(self):
        self.assertEqual(self.archive.advance(10), (1, 10))
        self.assertEqual(self.archive.advance(10), (1, 10))
        with self.assertRaises(ValueError):
            self.archive.advance(9)
        with self.assertRaises(ValueError):
            self.archive.advance(True)
        self.assertEqual(self.archive.advance(74), (11, 74))

    def test_chain_continuity_rules_for_eligible_pairs(self):
        # Legal rotation-style chain: old active gen retires at a higher end
        # value; a new same-label gen appears fully.
        self.assertTrue(self._ingest_rows(
            [(2, 'api', 5, 'active')], tick=10, fid=10))
        self.assertTrue(self._ingest_rows([
            (2, 'api', 8, 'retired'),
            (3, 'mid', 0, 'retired'),
            (4, 'api', 7, 'active'),
        ], tick=11, fid=11))
        # Regression on the matched active generation.
        with self.assertRaises(ArchiveError) as caught:
            self._ingest_rows(
                [(4, 'api', 6, 'active')], tick=12, fid=12)
        self.assertEqual(caught.exception.reason, 'frame_conflict')
        # A retired generation reappearing is a conflict (fresh archive).
        with TemporaryDirectory() as tmp:
            arc = MetricArchive(Path(tmp) / 'chain.db', sources=('s',))
            arc.ingest('s', 1, 1, 0, iter(pages_from_rows(
                [(1, 'api', 8, 'retired')])))
            with self.assertRaises(ArchiveError) as caught:
                arc.ingest('s', 2, 2, 0, iter(pages_from_rows(
                    [(1, 'api', 8, 'active')])))
            self.assertEqual(caught.exception.reason, 'frame_conflict')

        # An active generation vanishing from the eligible next frame conflicts.
        with TemporaryDirectory() as tmp:
            arc = MetricArchive(Path(tmp) / 'chain2.db', sources=('s',))
            arc.ingest('s', 1, 1, 0, iter(pages_from_rows(
                [(1, 'api', 5, 'active')])))
            with self.assertRaises(ArchiveError) as caught:
                arc.ingest('s', 2, 2, 0, iter(pages_from_rows(
                    [(2, 'other', 1, 'active')])))
            self.assertEqual(caught.exception.reason, 'frame_conflict')


# ---------------------------------------------------------------------------
# Concurrency: short-lived connections per operation serialize via SQLite.
# ---------------------------------------------------------------------------

class ConcurrencyTests(unittest.TestCase):

    def test_threaded_ingest_and_check_converge(self):
        import threading
        with TemporaryDirectory() as tmp:
            archive = MetricArchive(
                Path(tmp) / 'cc.db', sources=('s',))
            errors = []

            def writer(base):
                try:
                    for tick in range(base, base + 4):
                        fid = tick
                        archive.ingest(
                            's', tick, fid, 0,
                            iter(pages_from_rows(
                                [(1, 'm', tick, 'active')])))
                except BaseException as exc:  # pragma: no cover
                    errors.append(exc)

            threads = [threading.Thread(target=writer, args=(start,))
                       for start in (1, 5, 9)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(30)
            self.assertFalse(errors, errors)

            # Ticks 1..12 were written by three concurrent writers; fids equal
            # ticks and the stable generation grows by exactly one each interval,
            # so every interval is a proven reach at threshold 1.
            status, intervals = archive.check(
                'm', 1, 12, threshold=1, consecutive=1)
            self.assertEqual(
                intervals, tuple((tick, 1, ()) for tick in range(2, 13)))
            self.assertEqual(status, 'breach')
            # Reopen sees the same committed set.
            reopened = MetricArchive(Path(tmp) / 'cc.db', sources=('s',))
            status2, intervals2 = reopened.check(
                'm', 1, 12, threshold=1, consecutive=1)
            self.assertEqual((status2, intervals2), (status, intervals))


# ---------------------------------------------------------------------------
# Acceptance 2: resource bounds with the 4,096-row late frame.
# ---------------------------------------------------------------------------

class ResourceScaleTests(unittest.TestCase):

    def test_32_ticks_4096_rows_disk_and_heap_budgets(self):
        with TemporaryDirectory() as tmp:
            resdir = Path(tmp) / 'res'
            resdir.mkdir()
            archive_path = resdir / 'res.db'
            archive = MetricArchive(archive_path, sources=('s',))

            n_big = 4095

            def big_label(i):
                prefix = 'r%05d-' % i
                return prefix + 'b' * (128 - len(prefix))

            self.assertEqual(len(big_label(0).encode('utf-8')), 128)

            def frame_rows(t):
                rows = [(i + 1, big_label(i), i + 1, 'active')
                        for i in range(n_big)]
                if t <= 15:
                    rows.append((4096, 'api', 5, 'active'))
                elif t == 16:
                    rows.extend([
                        (4096, 'api', 8, 'retired'),
                        (4097, 'api-mid', 0, 'retired'),
                        (4098, 'api', 7, 'active'),
                    ])
                else:
                    rows.append((4098, 'api', 8, 'active'))
                rows.sort(key=lambda row: row[0])
                return rows

            # Two frames are the warm-up baseline.
            for tick in (1, 2):
                self.assertTrue(archive.ingest(
                    's', tick, tick, 0,
                    iter(pages_from_rows(frame_rows(tick)))))
            warm_bytes = dir_bytes(resdir)
            max_disk_growth = 0

            def import_with_disk_check(tick):
                nonlocal max_disk_growth
                self.assertTrue(archive.ingest(
                    's', tick, tick, 0,
                    iter(pages_from_rows(frame_rows(tick)))))
                growth = dir_bytes(resdir) - warm_bytes
                max_disk_growth = max(max_disk_growth, growth)
                self.assertLessEqual(
                    growth, 1 << 20,
                    'disk growth after tick %d was %d bytes'
                    % (tick, growth))

            for tick in list(range(3, 16)) + list(range(17, 33)):
                import_with_disk_check(tick)

            # Before the late fill the 15->17 window is unknown.
            status, intervals = archive.check(
                'api', 15, 17, threshold=1, consecutive=2)
            self.assertEqual(status, 'unknown')
            self.assertEqual(intervals[0][2], ('s',))

            # The补帧 pages are generated row-by-row on demand; the complete
            # frame is never pre-built as one list.
            def frame16_fresh_pages(page_size=64):
                total = n_big + 3
                index = 0
                while index < total:
                    page = []
                    for _ in range(page_size):
                        if index >= total:
                            break
                        if index < n_big:
                            i = index
                            page.append(
                                (i + 1, big_label(i), i + 1, 'active'))
                        elif index == n_big:
                            page.append((4096, 'api', 8, 'retired'))
                        elif index == n_big + 1:
                            page.append((4097, 'api-mid', 0, 'retired'))
                        else:
                            page.append((4098, 'api', 7, 'active'))
                        index += 1
                    chunk = tuple(page)
                    final = index >= total
                    yield (chunk, None if final else chunk[-1][0])

            ingest_peak, ingest_ret = peak_net(lambda: archive.ingest(
                's', 16, 16, 0, frame16_fresh_pages()))
            self.assertTrue(ingest_ret)
            self.assertLessEqual(
                ingest_peak, 512 * 1024,
                'ingest tracemalloc peak net %.1f KiB'
                % (ingest_peak / 1024))

            disk_growth_16 = dir_bytes(resdir) - warm_bytes
            max_disk_growth = max(max_disk_growth, disk_growth_16)
            self.assertLessEqual(disk_growth_16, 1 << 20)

            query_peak, query_result = peak_net(lambda: archive.check(
                'api', 15, 17, threshold=1, consecutive=2))
            self.assertLessEqual(
                query_peak, 512 * 1024,
                'query tracemalloc peak net %.1f KiB'
                % (query_peak / 1024))
            status, intervals = query_result
            self.assertEqual(status, 'breach')
            self.assertEqual(intervals, (
                (16, 10, ()),
                (17, 1, ()),
            ))

            # Still correct after reopening.
            reopened = MetricArchive(archive_path, sources=('s',))
            status2, intervals2 = reopened.check(
                'api', 15, 17, threshold=1, consecutive=2)
            self.assertEqual((status2, intervals2), (status, intervals))

            print('\n[archive-resource] warm=%d bytes  max disk growth after '
                  'warmup=%d bytes (%.1f KiB, limit 1024 KiB); '
                  'frame16 ingest heap peak net=%.1f KiB (limit 512 KiB); '
                  'post-fill query heap peak net=%.1f KiB; result=%s %s'
                  % (warm_bytes, max_disk_growth,
                     max_disk_growth / 1024,
                     ingest_peak / 1024, query_peak / 1024,
                     status, intervals))


if __name__ == '__main__':
    unittest.main(verbosity=2)
