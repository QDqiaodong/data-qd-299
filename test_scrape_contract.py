"""Contract tests for online rotation and resumable cumulative scrapes.

These scenarios mirror the task acceptance criteria.  The first scenario uses
real child processes with multiprocessing.Event sync points (no sleeps used to
judge blocking): the scrape child pauses inside ``begin_scrape``'s cut
callback while an independent writer process commits the rotation sequence,
then the collector is force-killed and its saved page cursor is recovered in a
fresh process.
"""

import gc
import multiprocessing as mp
import sqlite3
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from cardinality import (
    MAX_COUNT,
    MAX_PAGE_SIZE,
    RETIREMENT_BACKLOG_LIMIT,
    Counter,
    ScrapeError,
    Snapshot,
)


def read_all_pages(store, frame_id, page_size=64):
    """Drain a frame with the given page size and return all ordered rows."""
    rows = []
    cursor = None
    while True:
        page, next_after = store.read_scrape(frame_id, after=cursor, limit=page_size)
        rows.extend(page)
        if next_after is None:
            return rows
        cursor = next_after


# ---------------------------------------------------------------------------
# Cross-process workers (module level so fork children can reach them).
# ---------------------------------------------------------------------------

def _slow_scrape_worker(path, cut_ready, release_cut, stay_alive, out_queue):
    """Scrape process: freeze frame, pause in the cut callback, read page 1."""
    try:
        store = Counter(path, 2)

        def after_cut():
            # The cut is fixed and the frame is committed before this runs.
            cut_ready.set()
            if not release_cut.wait(30):
                out_queue.put(('callback_timeout',))

        frame_id, overflow = store.begin_scrape(after_cut=after_cut)
        out_queue.put(('begin', frame_id, overflow))
        page1, next_after = store.read_scrape(frame_id, after=None, limit=1)
        out_queue.put(('page1', page1, next_after))
        # Block here until the parent force-kills us; recovery state is fully
        # persisted in SQLite (frame id + cursor), not in this process.
        stay_alive.wait(120)
    except BaseException as exc:  # report any failure to the parent
        out_queue.put(('worker_error', repr(exc)))
        raise


def _rotation_writer_worker(path, writer_done, out_queue):
    """Independent write process performing the acceptance-1 mutation burst."""
    try:
        store = Counter(path, 2)
        store.observe('api', 3)                 # old api generation: 5 -> 8
        gen_api_old = store.rotate('api', 'worker')   # retire old api @8
        store.observe('worker', 4)              # worker generation count 4
        store.observe('api', 1)                  # old name unadmitted -> overflow
        gen_worker = store.rotate('worker', 'api')    # retire worker @4
        # api is re-admitted here under a fresh generation starting at zero.
        store.observe('api', 7)                  # new api generation: 0 -> 7
        writer_done.set()
        out_queue.put(('writer_ok', gen_api_old, gen_worker))
    except BaseException as exc:
        out_queue.put(('writer_error', repr(exc)))
        writer_done.set()
        raise


class SlowCollectorCrossProcessTests(unittest.TestCase):
    """Acceptance 1: slow collector, killed process, cursor recovery, rotation."""

    def test_old_page_recovery_same_name_new_generation_and_frame_chain(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            path = tmpdir / 'metrics.db'

            setup = Counter(path, 2)
            setup.observe('front', 2)
            setup.observe('api', 5)
            setup.observe('other', 2)  # the not-yet-admitted label -> overflow

            ctx = mp.get_context('fork')
            cut_ready = ctx.Event()
            release_cut = ctx.Event()
            stay_alive = ctx.Event()
            scrape_queue = ctx.Queue()
            writer_done = ctx.Event()
            writer_queue = ctx.Queue()

            scraper = ctx.Process(
                target=_slow_scrape_worker,
                args=(str(path), cut_ready, release_cut, stay_alive, scrape_queue))
            scraper.start()
            writer = None
            try:
                # Explicit sync point 1: the frame cut is fixed and the
                # callback is suspended (it has NOT returned).
                self.assertTrue(cut_ready.wait(15),
                                'scrape cut callback never started')

                # The independent writer commits the whole rotation burst
                # while the scrape callback is still parked.
                writer = ctx.Process(
                    target=_rotation_writer_worker,
                    args=(str(path), writer_done, writer_queue))
                writer.start()
                self.assertTrue(writer_done.wait(30), 'writer process hung')
                writer.join(15)
                writer_msg = writer_queue.get(timeout=5)
                self.assertEqual(writer.exitcode, 0,
                                 'writer exited non-zero: %r' % (writer_msg,))
                self.assertEqual(writer_msg[0], 'writer_ok', writer_msg)
                # Sync point 2: all writer commits are durable before the
                # callback is allowed to return.
                release_cut.set()

                begin_msg = scrape_queue.get(timeout=30)
                self.assertEqual(begin_msg[0], 'begin', begin_msg)
                _, frame_id, frozen_overflow = begin_msg
                self.assertEqual(frozen_overflow, 2)

                page_msg = scrape_queue.get(timeout=30)
                self.assertEqual(page_msg[0], 'page1', page_msg)
                _, page1, saved_cursor = page_msg
                self.assertEqual(page1, ((1, 'front', 2, 'active'),))
                self.assertEqual(saved_cursor, 1)

                # Force-end the still-live collector process; the saved frame
                # id and page cursor survive in SQLite.
                self.assertTrue(scraper.is_alive())
                scraper.kill()
                scraper.join(15)
                self.assertFalse(scraper.is_alive())
            finally:
                release_cut.set()
                if scraper.is_alive():
                    scraper.kill()
                    scraper.join(15)
                if writer is not None and writer.is_alive():
                    writer.terminate()
                    writer.join(5)
                scrape_queue.close()
                writer_queue.close()

            # Reopen in the test process, as a replacement collector would.
            store = Counter(path, 2)

            # Ack before the final page was delivered -> rejected, frame kept.
            with self.assertRaises(ScrapeError) as caught:
                store.ack_scrape(frame_id)
            self.assertEqual(caught.exception.reason, 'incomplete_frame')

            # Re-reading page 1 with identical parameters is identical.
            self.assertEqual(
                store.read_scrape(frame_id, after=None, limit=1),
                (((1, 'front', 2, 'active'),), 1))

            # Resume from the saved cursor: the frozen OLD api generation=5,
            # not its post-cut retirement value 8.
            recovered_page, next_after = store.read_scrape(
                frame_id, after=saved_cursor)
            self.assertEqual(recovered_page, ((2, 'api', 5, 'active'),))
            self.assertIsNone(next_after)

            # begin_scrape returns the same open frame identity and overflow.
            self.assertEqual(store.begin_scrape(), (frame_id, 2))

            # The frame is now fully delivered -> ack succeeds.
            self.assertTrue(store.ack_scrape(frame_id))

            # Next frame must show both retired generations, the re-admitted
            # same label under a new generation, and the grown overflow.
            frame2, overflow2 = store.begin_scrape()
            self.assertGreater(frame2, frame_id)
            self.assertEqual(overflow2, 3)
            frame2_rows = read_all_pages(store, frame2, page_size=2)
            self.assertEqual(frame2_rows, [
                (1, 'front', 2, 'active'),
                (2, 'api', 8, 'retired'),
                (3, 'worker', 4, 'retired'),
                (4, 'api', 7, 'active'),
            ])

            # Replaying the previous frame's ack returns False and does not
            # affect the current frame.
            self.assertFalse(store.ack_scrape(frame_id))
            self.assertEqual(
                store.read_scrape(frame2, None, 64)[0][0],
                (1, 'front', 2, 'active'))

            self.assertTrue(store.ack_scrape(frame2))

            # The following frame no longer delivers the two retired details.
            frame3, overflow3 = store.begin_scrape()
            self.assertEqual(overflow3, 3)
            self.assertEqual(read_all_pages(store, frame3), [
                (1, 'front', 2, 'active'),
                (4, 'api', 7, 'active'),
            ])
            self.assertTrue(store.ack_scrape(frame3))

            snapshot = store.snapshot()
            self.assertEqual(snapshot.series, (('api', 7), ('front', 2)))
            self.assertEqual(snapshot.overflow, 3)
            self.assertEqual(snapshot.retired, 12)   # 8 + 4
            self.assertEqual(snapshot.total, 24)       # 9 active + 12 retired + 3


class BacklogAndMigrationTests(unittest.TestCase):
    """Acceptance 2: 64-retirement cap, cursor guard, old DB, count ceiling."""

    def test_backlog_cap_cursor_guard_and_recovery(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'backlog.db'
            store = Counter(path, 1)
            store.observe('L0', 1)

            # Freeze a frame BEFORE filling the retirement backlog.
            frame0, overflow0 = store.begin_scrape()
            self.assertEqual((frame0, overflow0)[1], 0)

            current = 'L0'
            for i in range(RETIREMENT_BACKLOG_LIMIT):
                incoming = 'L%d' % (i + 1)
                generation = store.rotate(current, incoming)
                self.assertEqual(generation, i + 2)
                current = incoming

            self.assertEqual(current, 'L64')
            self.assertEqual(store.snapshot().series, ((current, 0),))

            # The 65th concurrent-effective rotation is rejected with the
            # backlog reason; the failed call consumes no generation/count.
            with self.assertRaises(ScrapeError) as caught:
                store.rotate(current, 'L65')
            self.assertEqual(caught.exception.reason,
                             'retirement_backlog_full')
            self.assertEqual(store.snapshot().series, ((current, 0),))

            # Ordinary observation on the active generation still works.
            self.assertEqual(store.observe(current, 5), current)
            self.assertEqual(store.snapshot().series, ((current, 5),))

            # Read and confirm the frame that predates all 64 retirements.
            # It contains only L0 as an active frozen row.
            rows0, end0 = store.read_scrape(frame0, None, MAX_PAGE_SIZE)
            self.assertEqual(rows0, ((1, 'L0', 1, 'active'),))
            self.assertIsNone(end0)
            self.assertTrue(store.ack_scrape(frame0))

            # That frame released no retired details, so the backlog is full.
            with self.assertRaises(ScrapeError) as caught:
                store.rotate(current, 'L65')
            self.assertEqual(caught.exception.reason,
                             'retirement_backlog_full')

            # The next frame actually delivers the 64 retired rows.
            frame1, _ = store.begin_scrape()

            # A later generation that really exists in this frame, used as a
            # cursor before any successful read, must be refused rather than
            # skipping the unread prefix.
            with self.assertRaises(ScrapeError) as caught:
                store.read_scrape(frame1, after=60, limit=10)
            self.assertEqual(caught.exception.reason, 'unread_cursor')
            with self.assertRaises(ScrapeError) as caught:
                store.read_scrape(frame1, after=65)
            self.assertEqual(caught.exception.reason, 'unread_cursor')

            frame1_rows = read_all_pages(store, frame1, page_size=17)
            self.assertEqual([row[0] for row in frame1_rows],
                             list(range(1, RETIREMENT_BACKLOG_LIMIT + 2)))
            retired_rows = [row for row in frame1_rows if row[3] == 'retired']
            self.assertEqual(len(retired_rows), RETIREMENT_BACKLOG_LIMIT)
            self.assertEqual(frame1_rows[-1], (65, 'L64', 5, 'active'))

            self.assertTrue(store.ack_scrape(frame1))

            # Backlog slots freed: the exact previously rejected rotation now
            # succeeds and allocates generation 66.
            new_generation = store.rotate('L64', 'L65')
            self.assertEqual(new_generation, 66)

            snapshot = store.snapshot()
            self.assertEqual(snapshot.series, (('L65', 0),))
            # Cumulative retired ending counts: L0 ended at 1, L64 ended at 5.
            self.assertEqual(snapshot.retired, 6)
            self.assertEqual(snapshot.total, 6)

            # Sequences and backlog state survive closing and reopening.
            reopened = Counter(path, 1)
            self.assertEqual(reopened.snapshot().retired, 6)
            frame2, _ = reopened.begin_scrape()
            self.assertEqual(frame2, frame1 + 1)
            self.assertEqual(read_all_pages(reopened, frame2),
                             [(65, 'L64', 5, 'retired'),
                              (66, 'L65', 0, 'active')])
            self.assertTrue(reopened.ack_scrape(frame2))

    def test_old_format_database_reopen_keeps_counts_overflow_and_generations(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            old_path = tmpdir / 'old_format.db'

            # Craft a database exactly as the original (pre-rotation) version
            # would have written it.
            db = sqlite3.connect(old_path)
            db.execute('CREATE TABLE policy (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'series_limit INTEGER NOT NULL, overflow INTEGER NOT NULL)')
            db.execute('INSERT INTO policy VALUES (1, 3, 7)')
            db.execute('CREATE TABLE counters (label TEXT PRIMARY KEY, count INTEGER NOT NULL)')
            db.executemany('INSERT INTO counters (label, count) VALUES (?, ?)',
                           [('zeta', 3), ('alpha', 10), ('mid', 5)])
            db.commit()
            db.close()

            store = Counter(old_path, 3)
            self.assertEqual(
                store.snapshot(),
                Snapshot((('alpha', 10), ('mid', 5), ('zeta', 3)), 7))
            self.assertEqual(store.snapshot().total, 25)
            generations = dict(sqlite3.connect(old_path).execute(
                'SELECT label, generation FROM counters').fetchall())
            # Initial generations assigned once, sorted by label.
            self.assertEqual(generations, {'alpha': 1, 'mid': 2, 'zeta': 3})

            # Reopening does not re-assign or perturb anything.
            Counter(old_path, 3)
            generations_again = dict(sqlite3.connect(old_path).execute(
                'SELECT label, generation FROM counters').fetchall())
            self.assertEqual(generations_again, generations)

            # Migration leaves the new rotation API fully usable.
            self.assertEqual(store.rotate('zeta', 'new-label'), 4)
            self.assertEqual(store.snapshot().series,
                             (('alpha', 10), ('mid', 5), ('new-label', 0)))

            # A persisted quota mismatch is still a ValueError.
            with self.assertRaises(ValueError):
                Counter(old_path, 2)

    def test_count_at_signed_64_ceiling_failure_leaves_snapshot_and_frame_unchanged(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            path = tmpdir / 'ceiling.db'
            store = Counter(path, 1)
            store.observe('maxed', MAX_COUNT)

            frame_id, _ = store.begin_scrape()
            snapshot_before = store.snapshot()
            page_before = store.read_scrape(frame_id, None, 64)[0]

            with self.assertRaises(OverflowError):
                store.observe('maxed', 1)

            self.assertEqual(store.snapshot(), snapshot_before)
            page_after = store.read_scrape(frame_id, None, 64)[0]
            self.assertEqual(page_after, page_before)
            self.assertEqual(page_after, ((1, 'maxed', MAX_COUNT, 'active'),))

            # Overflow has the same ceiling and rollback guarantee (zero slots).
            zero = Counter(tmpdir / 'zero.db', 0)
            zero.observe('label-a', MAX_COUNT)
            with self.assertRaises(OverflowError):
                zero.observe('label-b', 1)
            self.assertEqual(zero.snapshot(), Snapshot((), MAX_COUNT))


class ScaleAndMemoryTests(unittest.TestCase):
    """Acceptance 3: 16,384 near-128-byte labels and the hot-series file budget."""

    def test_16384_labels_pagination_covers_all_values_within_heap_budget(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'big.db'
            store = Counter(path, 16384)
            expected = {}
            for i in range(16384):
                label = ('l%05d-' % i) + 'a' * (128 - len('l%05d-' % i))
                self.assertEqual(len(label.encode('utf-8')), 128)
                store.observe(label, 1)
                expected[i + 1] = label

            def peak_traced_bytes(call):
                gc.collect()
                tracemalloc.start(25)
                try:
                    baseline_current, _ = tracemalloc.get_traced_memory()
                    result = call()
                    current, peak = tracemalloc.get_traced_memory()
                    # Peak live heap relative to the tiny baseline at start.
                    return max(0, peak - baseline_current), result
                finally:
                    tracemalloc.stop()

            begin_delta, (frame_id, overflow) = peak_traced_bytes(
                lambda: store.begin_scrape())
            print('\n[contract] begin_scrape heap peak net +%.1f KiB '
                  '(frame=%d overflow=%d)' % (begin_delta / 1024, frame_id, overflow))
            self.assertLessEqual(begin_delta, 1 << 20,
                                 'begin_scrape exceeded 1 MiB Python heap peak')

            read_delta, first_page = peak_traced_bytes(
                lambda: store.read_scrape(frame_id, None, 64))
            print('[contract] read_scrape(limit=64) heap peak net +%.1f KiB '
                  'rows=%d next_after=%s'
                  % (read_delta / 1024, len(first_page[0]), first_page[1]))
            self.assertLessEqual(read_delta, 1 << 20,
                                 'read_scrape exceeded 1 MiB Python heap peak')
            self.assertEqual(len(first_page[0]), 64)
            self.assertEqual(first_page[1], 64)

            # Re-reading the same first page with identical parameters is stable.
            self.assertEqual(store.read_scrape(frame_id, None, 64), first_page)

            # Drain with varying page sizes; every original value must appear
            # exactly once, in generation order.
            seen = []
            cursor = None
            page_sizes = [64, 1, 3, 64, 17, 2, 63, 5, 64]
            page_index = 0
            while True:
                size = page_sizes[page_index % len(page_sizes)]
                page, next_after = store.read_scrape(
                    frame_id, after=cursor, limit=size)
                seen.extend(page)
                page_index += 1
                if next_after is None:
                    break
                cursor = next_after

            self.assertEqual(len(seen), 16384)
            self.assertEqual(len({row[0] for row in seen}), 16384)
            self.assertEqual([row[0] for row in seen], list(range(1, 16385)))
            for generation, label, count, state in seen:
                self.assertEqual(label, expected[generation])
                self.assertEqual(count, 1)
                self.assertEqual(state, 'active')
            self.assertTrue(store.ack_scrape(frame_id))

    def test_8192_observes_on_one_hot_generation_add_under_64kiB_files(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            path = directory / 'hot.db'
            store = Counter(path, 1)
            store.observe('hot', 1)

            frame_id, _ = store.begin_scrape()
            frozen_page, end = store.read_scrape(frame_id, None, 64)
            self.assertEqual(frozen_page, ((1, 'hot', 1, 'active'),))
            self.assertIsNone(end)

            def directory_bytes():
                return sum(entry.stat().st_size
                           for entry in directory.rglob('*') if entry.is_file())

            bytes_before = directory_bytes()
            for _ in range(8192):
                store.observe('hot', 1)
            bytes_after = directory_bytes()
            growth = bytes_after - bytes_before
            print('\n[contract] hot-series 8192 observes directory bytes %d -> %d '
                  '(net +%d bytes = %.2f KiB, limit 64 KiB)'
                  % (bytes_before, bytes_after, growth, growth / 1024))
            self.assertLessEqual(growth, 64 * 1024)

            # The open frame still serves the frozen count.
            self.assertEqual(
                store.read_scrape(frame_id, None, 64)[0],
                ((1, 'hot', 1, 'active'),))
            self.assertTrue(store.ack_scrape(frame_id))

            # The next frame carries the complete cumulative value.
            next_frame, _ = store.begin_scrape()
            self.assertEqual(
                read_all_pages(store, next_frame),
                [(1, 'hot', 8193, 'active')])
            self.assertTrue(store.ack_scrape(next_frame))


class ProtocolUnitTests(unittest.TestCase):
    """Fast edge-case and validation coverage for the new API."""

    def test_snapshot_two_argument_construction_and_equality_unchanged(self):
        snap = Snapshot((('api', 3),), 5)
        self.assertEqual(snap.series, (('api', 3),))
        self.assertEqual(snap.overflow, 5)
        self.assertEqual(snap.retired, 0)
        self.assertEqual(snap.total, 8)
        self.assertEqual(snap, Snapshot((('api', 3),), 5, 0))
        self.assertNotEqual(snap, Snapshot((('api', 3),), 6))

    def test_rotate_validation_and_failed_calls_do_not_consume_generation(self):
        with TemporaryDirectory() as tmp:
            store = Counter(Path(tmp) / 'r.db', 2)
            store.observe('a', 1)
            store.observe('b', 1)

            with self.assertRaises(ValueError):
                store.rotate('', 'c')
            with self.assertRaises(ValueError):
                store.rotate('a', '')
            with self.assertRaises(ValueError):
                store.rotate('a', 'b')          # incoming already admitted
            with self.assertRaises(ValueError):
                store.rotate('missing', 'c')    # outgoing not admitted
            with self.assertRaises(ValueError):
                store.rotate('a', 'a')          # same label

            small = Counter(Path(tmp) / 'small.db', 3)
            small.observe('only', 1)
            with self.assertRaises(ValueError):
                small.rotate('only', 'new')     # quota not full

            # The failed rotations above allocated nothing; the first valid
            # rotation therefore uses generation 3 (a=1, b=2).
            self.assertEqual(store.rotate('a', 'c'), 3)
            self.assertEqual(store.snapshot().series,
                             (('b', 1), ('c', 0)))

    def test_same_label_readmission_gets_a_fresh_generation(self):
        with TemporaryDirectory() as tmp:
            store = Counter(Path(tmp) / 'g.db', 1)
            store.observe('same', 2)           # generation 1
            self.assertEqual(store.rotate('same', 'other'), 2)
            self.assertEqual(store.rotate('other', 'same'), 3)
            store.observe('same', 7)

            frame_id, _ = store.begin_scrape()
            rows = read_all_pages(store, frame_id)
            self.assertEqual(rows, [
                (1, 'same', 2, 'retired'),
                (2, 'other', 0, 'retired'),
                (3, 'same', 7, 'active'),
            ])

    def test_empty_frame_requires_explicit_end_page_and_zero_slot_overflow(self):
        with TemporaryDirectory() as tmp:
            store = Counter(Path(tmp) / 'empty.db', 0)
            store.observe('ghost', 9)          # zero slots -> overflow only

            frame_id, overflow = store.begin_scrape()
            self.assertEqual(overflow, 9)
            with self.assertRaises(ScrapeError) as caught:
                store.ack_scrape(frame_id)
            self.assertEqual(caught.exception.reason, 'incomplete_frame')

            self.assertEqual(store.read_scrape(frame_id), ((), None))
            self.assertTrue(store.ack_scrape(frame_id))

            # A second frame is empty as well once overflow... overflow is a
            # scalar frozen per frame; the new frame still reports it.
            frame2, overflow2 = store.begin_scrape()
            self.assertEqual(overflow2, 9)
            empty_page, empty_end = store.read_scrape(frame2, limit=1)
            self.assertEqual(empty_page, ())
            self.assertIsNone(empty_end)
            self.assertTrue(store.ack_scrape(frame2))

    def test_frame_ids_are_monotonic_and_survive_reopen(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'f.db'
            store = Counter(path, 1)
            store.observe('a', 1)
            f1, _ = store.begin_scrape()
            read_all_pages(store, f1)
            self.assertTrue(store.ack_scrape(f1))
            store2 = Counter(path, 1)
            f2, _ = store2.begin_scrape()
            self.assertEqual(f2, f1 + 1)
            read_all_pages(store2, f2)
            self.assertTrue(store2.ack_scrape(f2))

    def test_cursor_rules_persist_across_reopen(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'cur.db'
            store = Counter(path, 3)
            for label in ('a', 'b', 'c'):
                store.observe(label, 1)
            frame_id, _ = store.begin_scrape()

            page1, cursor1 = store.read_scrape(frame_id, None, limit=1)
            self.assertEqual(page1, ((1, 'a', 1, 'active'),))
            self.assertEqual(cursor1, 1)

            # A real later generation that was never handed out as a cursor.
            with self.assertRaises(ScrapeError) as caught:
                store.read_scrape(frame_id, after=3)
            self.assertEqual(caught.exception.reason, 'unread_cursor')

            # Restart with only the saved cursor; the approved cursor works.
            reopened = Counter(path, 3)
            page2, cursor2 = reopened.read_scrape(frame_id, after=cursor1, limit=1)
            self.assertEqual(page2, ((2, 'b', 1, 'active'),))
            self.assertEqual(cursor2, 2)
            page3, end = reopened.read_scrape(frame_id, after=cursor2, limit=1)
            self.assertEqual(page3, ((3, 'c', 1, 'active'),))
            self.assertIsNone(end)
            self.assertTrue(reopened.ack_scrape(frame_id))

    def test_read_parameter_validation_rejects_bools_and_bad_ranges(self):
        with TemporaryDirectory() as tmp:
            store = Counter(Path(tmp) / 'v.db', 1)
            store.observe('a', 1)
            frame_id, _ = store.begin_scrape()

            for bad_frame in (0, -1, True, False, 1.0, '1', None):
                with self.assertRaises(ValueError):
                    store.read_scrape(bad_frame)
            for bad_after in (0, -2, True, False, 1.5, '1'):
                with self.assertRaises(ValueError):
                    store.read_scrape(frame_id, after=bad_after)
            for bad_limit in (0, -1, MAX_PAGE_SIZE + 1, True, False, 1.0, '64'):
                with self.assertRaises(ValueError):
                    store.read_scrape(frame_id, limit=bad_limit)
            for bad_frame in (0, True, 'x'):
                with self.assertRaises(ValueError):
                    store.ack_scrape(bad_frame)

    def test_unknown_frame_and_ack_lifecycle_errors(self):
        with TemporaryDirectory() as tmp:
            store = Counter(Path(tmp) / 'u.db', 1)
            store.observe('a', 1)
            f1, _ = store.begin_scrape()
            with self.assertRaises(ScrapeError) as caught:
                store.read_scrape(999)
            self.assertEqual(caught.exception.reason, 'unknown_frame')
            with self.assertRaises(ScrapeError) as caught:
                store.ack_scrape(999)
            self.assertEqual(caught.exception.reason, 'unknown_frame')

            read_all_pages(store, f1)
            self.assertTrue(store.ack_scrape(f1))
            # Reading a closed frame is unknown.
            with self.assertRaises(ScrapeError) as caught:
                store.read_scrape(f1)
            self.assertEqual(caught.exception.reason, 'unknown_frame')

            f2, _ = store.begin_scrape()
            # Replaying the latest acked id (f1) returns False, even though f2
            # is now the current open frame.
            self.assertFalse(store.ack_scrape(f1))
            # Acking the closed f1 again is still the replay rule (last acked).
            self.assertFalse(store.ack_scrape(f1))
            read_all_pages(store, f2)
            self.assertTrue(store.ack_scrape(f2))
            # Now f1 is a closed frame that is not the latest acked id.
            with self.assertRaises(ScrapeError) as caught:
                store.ack_scrape(f1)
            self.assertEqual(caught.exception.reason, 'unknown_frame')

    def test_cut_callback_exception_propagates_and_frame_stays_recoverable(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'cb.db'
            store = Counter(path, 2)
            store.observe('a', 1)
            boom = RuntimeError('cut callback failure')

            def failing_callback():
                raise boom

            with self.assertRaises(RuntimeError) as caught:
                store.begin_scrape(after_cut=failing_callback)
            self.assertIs(caught.exception, boom)

            # The committed frame is complete and recoverable; counts untouched.
            frame_id, overflow = store.begin_scrape()
            self.assertEqual((frame_id, overflow), (1, 0))
            self.assertEqual(read_all_pages(store, frame_id),
                             [(1, 'a', 1, 'active')])
            self.assertTrue(store.ack_scrape(frame_id))
            self.assertEqual(store.snapshot().series, (('a', 1),))

    def test_large_legacy_quota_keeps_old_api_behavior(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'big-limit.db'
            store = Counter(path, 20000)  # beyond the new supported 16384
            store.observe('a', 3)
            store.observe('b', 4)
            self.assertEqual(store.snapshot(),
                             Snapshot((('a', 3), ('b', 4)), 0))
            # Slots are far from full -> rotation is a ValueError, old behavior
            # of the quota is unchanged.
            with self.assertRaises(ValueError):
                store.rotate('a', 'c')
            # Overflow admission still works once a (simulated) full quota is
            # not reachable here; direct policy check confirms persistence.
            self.assertEqual(store.limit, 20000)


if __name__ == '__main__':
    unittest.main(verbosity=2)
