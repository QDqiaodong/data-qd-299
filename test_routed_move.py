"""Contract tests for RoutedCounter: two-shard online namespace migration.

Covers the task's acceptance path with real SQLite ledgers and a fork child
that is force-killed immediately after preparing the first batch item:

  * first registration conformance and persistent identity binding
    (MoveError('shard_conflict') on replaced/foreign ledgers);
  * crash-safe prepare/resume with UTF-8 byte order and target-only previews
    that track committed counts and reject overflowing writes atomically;
  * whole-batch destination reservations (prepared and unprepared items
    count), source overflow-only treatment of unselected namespace labels,
    diagnostic window weights;
  * switch branch: new destination generations carrying exact cumulative
    counts, one skipped frame id per ledger -> MetricArchive evidence gap,
    grand-total conservation and retired-total locality;
  * cancel branch: reverse-order undo, preview clear, reservation release so
    the blocked target label slots from its new increment only, and a
    consecutive west frame pair giving the archive delta 8;
  * the single-empty-slot fixture where a rejected whole-batch reservation
    leaves the slot for a normal observation;
  * validation, error reasons, sequence exhaustion and concurrency.
"""

import multiprocessing as mp
import os
import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from cardinality import (
    MAX_COUNT,
    MOVE_MAX_MEMBERS,
    Counter,
    MetricArchive,
    MoveError,
    RoutedCounter,
)

INITIAL_ROUTES = {'api': 'west', 'node': 'west', 'ops': 'east'}
WEST_LIMIT = 4
EAST_LIMIT = 3


def drain_frame(counter, frame_id, page_size=64):
    """Drain a frame to its cursor-None final page; return the page list."""
    pages = []
    cursor = None
    while True:
        rows, next_after = counter.read_scrape(
            frame_id, after=cursor, limit=page_size)
        pages.append((rows, next_after))
        if next_after is None:
            return pages
        cursor = next_after


def build_world(tmp):
    """Build the acceptance fixture at the frozen-frame / window point.

    west (quota 4): api/a=5, api/b=2, node/health=10; one original rotation
    retires node/old at ending count 3 and admits zero-value node/zero.
    east (quota 3): only ops/used=11.  Both old frames are frozen and fully
    paged (not yet acked) and both overflow windows are open.
    """
    d = Path(tmp)
    west_path = d / 'west.db'
    east_path = d / 'east.db'
    router_path = d / 'router.db'

    west = Counter(west_path, WEST_LIMIT)
    west.observe('api/a', 5)
    west.observe('api/b', 2)
    west.observe('node/health', 10)
    west.observe('node/old', 3)
    west.rotate('node/old', 'node/zero')  # retire node/old gen @3, zero gen

    east = Counter(east_path, EAST_LIMIT)
    east.observe('ops/used', 11)

    router = RoutedCounter(
        router_path,
        shards={'west': west, 'east': east},
        routes=dict(INITIAL_ROUTES))

    west_fid, west_ov = router.begin_scrape('west')
    east_fid, east_ov = router.begin_scrape('east')
    west_pages = drain_frame(west, west_fid)
    east_pages = drain_frame(east, east_fid)

    west.open_overflow_window(1, capacity=8)
    east.open_overflow_window(1, capacity=8)

    return SimpleNamespace(
        d=d, west_path=west_path, east_path=east_path,
        router_path=router_path, west=west, east=east, router=router,
        west_fid=west_fid, west_ov=west_ov, west_pages=west_pages,
        east_fid=east_fid, east_ov=east_ov, east_pages=east_pages)


def advance_to_halfway(tmp):
    """The shared acceptance half-way state (in-process boundary reopen).

    Begins the api->east move, prepares only api/a with limit=1 through a
    freshly reopened router, then applies every half-way observation and
    settles the old frames/windows.  Returns the bundle with the active
    router/handles and move id.
    """
    b = build_world(tmp)
    move_id = b.router.begin_move('api', 'east')
    self_status = b.router.move_status()
    assert self_status == (move_id, 'preparing', 0, 2), self_status

    # Simulate a process boundary: discard the first router/handles and
    # reopen with swapped shard dict order.
    west = Counter(b.west_path, WEST_LIMIT)
    east = Counter(b.east_path, EAST_LIMIT)
    router = RoutedCounter(
        b.router_path, shards={'east': east, 'west': west},
        routes=dict(INITIAL_ROUTES))
    status = router.step_move(move_id, 1)
    assert status == (move_id, 'preparing', 1, 2), status
    assert east.preview_move(move_id, 'api/a') == (1, 5)
    assert east.preview_move(move_id, 'api/b') is None

    # The +7 lands on the source under its original generation and refreshes
    # the standalone target preview to 12.
    assert router.observe('api/a', 7) == ('west', 1)
    assert east.preview_move(move_id, 'api/a') == (1, 12)

    # A ceiling violation rolls back: preview and cumulative stay at 12.
    try:
        router.observe('api/a', MAX_COUNT)
    except OverflowError:
        pass
    else:  # pragma: no cover
        raise AssertionError('expected OverflowError')
    assert east.preview_move(move_id, 'api/a') == (1, 12)
    assert dict(west.snapshot().series)['api/a'] == 12

    # Destination whole-batch reservation (2 slots) blocks ops/new; the
    # existing ops/used keeps accumulating.
    assert router.observe('ops/new', 13) == ('east', None)
    assert east.snapshot().overflow == 13
    assert dict(east.snapshot().series)['ops/used'] == 11
    assert router.observe('ops/used', 2) == ('east', 1)
    assert dict(east.snapshot().series)['ops/used'] == 13

    # Source side: a label from another namespace is full/regular capacity;
    # the unselected api/new is forced to source overflow; node/health grows.
    assert router.observe('node/new', 4) == ('west', None)
    assert router.observe('api/new', 6) == ('west', None)
    assert router.observe('node/health', 1) == ('west', 3)
    assert west.snapshot().overflow == 10
    assert dict(west.snapshot().series)['node/health'] == 11

    # Settle the frozen old frames and the diagnostic windows.
    assert west.ack_scrape(b.west_fid) is True
    assert east.ack_scrape(b.east_fid) is True
    west_report = west.close_overflow_window(1)
    east_report = east.close_overflow_window(1)
    assert west_report['weight'] == 10
    assert east_report['weight'] == 13

    b.move_id = move_id
    b.r = router
    b.west2 = west
    b.east2 = east
    return b


def _prepare_first_worker(router_path, west_path, east_path, move_id,
                           ready_queue, hold_event):
    """Fork child: reopen the router, prepare exactly one item, then park."""
    try:
        west = Counter(west_path, WEST_LIMIT)
        east = Counter(east_path, EAST_LIMIT)
        router = RoutedCounter(
            router_path, shards={'west': west, 'east': east},
            routes=dict(INITIAL_ROUTES))
        status = router.step_move(move_id, 1)
        preview = east.preview_move(move_id, 'api/a')
        ready_queue.put(('prepared', status, preview))
        hold_event.wait(60)
    except BaseException as exc:  # report and re-raise to fail the parent
        ready_queue.put(('error', repr(exc)))
        raise


class RoutedValidationTests(unittest.TestCase):
    def test_bad_construction_parameters_raise_value_error(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            west = Counter(d / 'west.db', 4)
            east = Counter(d / 'east.db', 3)
            other = Counter(d / 'other.db', 1)

            with self.assertRaises(ValueError):
                RoutedCounter(d / 'r.db', shards={'west': west},
                             routes={'api': 'west'})
            with self.assertRaises(ValueError):
                RoutedCounter(
                    d / 'r.db',
                    shards={'west': west, 'east': east, 'x': other},
                    routes={'api': 'west'})
            with self.assertRaises(ValueError):
                RoutedCounter(d / 'r.db',
                               shards={'west': west, 'east': 'not-a-counter'},
                               routes={'api': 'west'})
            with self.assertRaises(ValueError):
                RoutedCounter(d / 'r.db', shards={'west': west, 'east': east},
                               routes={})
            with self.assertRaises(ValueError):
                RoutedCounter(d / 'r.db', shards={'west': west, 'east': east},
                               routes={'Api': 'west'})
            with self.assertRaises(ValueError):
                RoutedCounter(d / 'r.db', shards={'west': west, 'east': east},
                               routes={'a' * 17: 'west'})
            with self.assertRaises(ValueError):
                RoutedCounter(d / 'r.db', shards={'west': west, 'east': east},
                               routes={'api': 'ghost'})
            with self.assertRaises(ValueError):
                # Router file must be a third, distinct ordinary file.
                RoutedCounter(d / 'west.db',
                               shards={'west': west, 'east': east},
                               routes={'api': 'west'})
            long_name = 's' * 33
            with self.assertRaises(ValueError):
                RoutedCounter(d / 'r.db',
                               shards={long_name: west, 'east': east},
                               routes={'api': long_name})
            # routes must be a dict, not a sequence.
            with self.assertRaises(ValueError):
                RoutedCounter(d / 'r2.db', shards={'west': west, 'east': east},
                               routes=[('api', 'west')])

    def test_bad_managed_labels_and_step_limits(self):
        with TemporaryDirectory() as tmp:
            b = build_world(tmp)
            r = b.router
            # Only the namespace prefix has the strict grammar; the suffix is
            # any nonempty string that passes the original 128-byte label rule.
            for bad in ('api', 'api/', '/a', 'API/a', '1api/a',
                        'api' + 'x' * 16 + '/a'):
                with self.assertRaises(ValueError):
                    r.observe(bad, 1)
            with self.assertRaises(ValueError):
                r.observe('api/a', 0)
            with self.assertRaises(ValueError):
                r.observe('api/a', True)  # bool is not a valid increment
            mid = r.begin_move('api', 'east')
            with self.assertRaises(ValueError):
                r.step_move(mid, True)
            with self.assertRaises(ValueError):
                r.step_move(mid, 0)
            with self.assertRaises(ValueError):
                r.step_move(mid, 33)
            with self.assertRaises(ValueError):
                r.step_move('not-an-id')

    def test_initial_conformance_rejects_foreign_active_labels(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            # Active label without a managed namespace/suffix shape.
            west = Counter(d / 'west.db', 4)
            west.observe('api/a', 1)
            west.observe('bare', 2)
            east = Counter(d / 'east.db', 3)
            east.observe('ops/x', 1)
            with self.assertRaises(ValueError):
                RoutedCounter(
                    d / 'r.db', shards={'west': west, 'east': east},
                    routes=dict(INITIAL_ROUTES))

            # Label whose namespace routes to the other shard.
            west2 = Counter(d / 'west2.db', 4)
            west2.observe('ops/x', 1)
            east2 = Counter(d / 'east2.db', 3)
            with self.assertRaises(ValueError):
                RoutedCounter(
                    d / 'r2.db', shards={'west': west2, 'east': east2},
                    routes={'api': 'west', 'node': 'west', 'ops': 'east'})

            # Namespace missing from the initial route map.
            west3 = Counter(d / 'west3.db', 4)
            west3.observe('other/x', 1)
            east3 = Counter(d / 'east3.db', 3)
            with self.assertRaises(ValueError):
                RoutedCounter(
                    d / 'r3.db', shards={'west': west3, 'east': east3},
                    routes=dict(INITIAL_ROUTES))

    def test_identity_binding_conflicts(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            west = Counter(d / 'west.db', 4)
            west.observe('api/a', 1)
            east = Counter(d / 'east.db', 3)
            east.observe('ops/x', 1)
            router = RoutedCounter(
                d / 'router.db', shards={'west': west, 'east': east},
                routes={'api': 'west', 'ops': 'east'})
            self.assertEqual(router.owner('api'), 'west')

            # Same shard name opening a DIFFERENT ledger file identity.
            replacement = Counter(d / 'west-replaced.db', 4)
            replacement.observe('api/a', 9)
            with self.assertRaises(MoveError) as caught:
                RoutedCounter(
                    d / 'router.db',
                    shards={'west': replacement, 'east': east},
                    routes={'api': 'west', 'ops': 'east'})
            self.assertEqual(caught.exception.reason, 'shard_conflict')

            # A second router set trying to bind the already-bound ledger.
            east_other = Counter(d / 'east-other.db', 3)
            with self.assertRaises(MoveError) as caught:
                RoutedCounter(
                    d / 'router2.db',
                    shards={'west': Counter(d / 'west.db', 4),
                            'east': east_other},
                    routes={'api': 'west', 'ops': 'east'})
            self.assertEqual(caught.exception.reason, 'shard_conflict')

    def test_reopen_keeps_committed_routes_and_reconciles_orphans(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            west = Counter(d / 'west.db', 4)
            west.observe('api/a', 5)
            east = Counter(d / 'east.db', 3)
            east.observe('ops/x', 1)
            router = RoutedCounter(
                d / 'router.db', shards={'west': west, 'east': east},
                routes={'api': 'west', 'ops': 'east'})
            mid = router.begin_move('api', 'east')
            router.step_move(mid)
            self.assertEqual(router.finish_move(mid), 'east')
            self.assertEqual(router.owner('api'), 'east')

            # Reopen with swapped order and the ORIGINAL initial map
            # (api->west): committed routes must win, no reinitialization.
            west2 = Counter(d / 'west.db', 4)
            east2 = Counter(d / 'east.db', 3)
            reopened = RoutedCounter(
                d / 'router.db', shards={'east': east2, 'west': west2},
                routes={'api': 'west', 'ops': 'east'})
            self.assertEqual(reopened.owner('api'), 'east')
            self.assertIsNone(reopened.move_status())

            # Orphan shard-side rows from a crashed terminal cleanup are swept.
            with east2._db(write=True) as db:
                db.execute(
                    'INSERT INTO move_previews VALUES (999, ?, 1, 5)',
                    ('ghost/x',))
                db.execute(
                    'INSERT INTO move_slot_holds VALUES (999, 2)')
                db.execute(
                    'INSERT INTO router_move_cuts VALUES (999, ?, NULL)',
                    ('x',))
            RoutedCounter(
                d / 'router.db', shards={'west': west2, 'east': east2},
                routes={'api': 'west', 'ops': 'east'})
            with east2._db() as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM move_previews').fetchone()[0],
                    0)
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM move_slot_holds').fetchone()[0],
                    0)
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM router_move_cuts').fetchone()[0],
                    0)


class HalfwayCrashAcceptanceTests(unittest.TestCase):
    def test_crash_after_first_prepare_preview_reservation_and_diagnostics(self):
        ctx = mp.get_context('fork')
        with TemporaryDirectory() as tmp:
            b = build_world(tmp)
            d = Path(tmp)
            router = b.router
            west, east = b.west, b.east

            move_id = router.begin_move('api', 'east')
            self.assertTrue(1 <= move_id <= MAX_COUNT)
            self.assertEqual(router.move_status(),
                             (move_id, 'preparing', 0, 2))

            # Frame opening is gated while the move is in flight; frames
            # already frozen remain readable through their Counter handles.
            with self.assertRaises(MoveError) as caught:
                router.begin_scrape('west')
            self.assertEqual(caught.exception.reason, 'move_in_progress')
            with self.assertRaises(MoveError) as caught:
                router.begin_scrape('east')
            self.assertEqual(caught.exception.reason, 'move_in_progress')
            with self.assertRaises(MoveError) as caught:
                router.begin_move('node', 'east')
            self.assertEqual(caught.exception.reason, 'move_in_progress')

            # Independent process prepares the first UTF-8-ordered item with
            # limit=1 and is force-killed after the step result is durable.
            # The park event is only used to keep the child alive; after the
            # kill we never set it (notifying a condition whose forked waiter
            # was SIGKILLed can block the parent).
            hold = ctx.Event()
            queue = ctx.Queue()
            child = ctx.Process(
                target=_prepare_first_worker,
                args=(str(b.router_path), str(b.west_path),
                      str(b.east_path), move_id, queue, hold))
            child.start()
            try:
                message = queue.get(timeout=30)
                self.assertEqual(message[0], 'prepared', message)
                _tag, status, preview = message
                self.assertEqual(status, (move_id, 'preparing', 1, 2))
                self.assertEqual(preview, (1, 5))  # api/a source gen 1 @5
                self.assertTrue(child.is_alive())
                child.kill()
                child.join(15)
                self.assertFalse(child.is_alive())
            finally:
                if child.is_alive():
                    child.kill()
                    child.join(15)
                queue.close()

            # Reopen in fresh handles (order swapped): progress survived.
            west2 = Counter(b.west_path, WEST_LIMIT)
            east2 = Counter(b.east_path, EAST_LIMIT)
            router2 = RoutedCounter(
                b.router_path, shards={'east': east2, 'west': west2},
                routes=dict(INITIAL_ROUTES))
            self.assertEqual(router2.move_status(),
                             (move_id, 'preparing', 1, 2))
            self.assertEqual(east2.preview_move(move_id, 'api/a'), (1, 5))
            self.assertIsNone(east2.preview_move(move_id, 'api/b'))
            with self.assertRaises(MoveError) as caught:
                router2.finish_move(move_id)
            self.assertEqual(caught.exception.reason, 'not_ready')

            # +7 still lands on west under the original generation.
            self.assertEqual(router2.observe('api/a', 7), ('west', 1))

            # Hide BOTH the source ledger and the router database; the target
            # Counter alone must still serve the refreshed preview (12).
            hidden_west = d / 'west.db.hidden'
            hidden_router = d / 'router.db.hidden'
            os.rename(b.west_path, hidden_west)
            os.rename(b.router_path, hidden_router)
            try:
                preview_only = Counter(b.east_path, EAST_LIMIT)
                self.assertEqual(
                    preview_only.preview_move(move_id, 'api/a'), (1, 12))
                self.assertIsNone(
                    preview_only.preview_move(move_id, 'api/b'))
            finally:
                os.rename(hidden_west, b.west_path)
                os.rename(hidden_router, b.router_path)

            # An increment that crosses the signed-64 ceiling is rejected:
            # no count, preview, generation or diagnostic weight changes.
            with self.assertRaises(OverflowError):
                router2.observe('api/a', MAX_COUNT)
            self.assertEqual(east2.preview_move(move_id, 'api/a'), (1, 12))
            self.assertEqual(dict(west2.snapshot().series)['api/a'], 12)

            # Destination reservation covers the whole batch of 2 even though
            # only api/a is prepared: ops/new spills, ops/used accumulates.
            self.assertEqual(router2.observe('ops/new', 13), ('east', None))
            east_snap = east2.snapshot()
            self.assertEqual(east_snap.overflow, 13)
            self.assertEqual(dict(east_snap.series)['ops/used'], 11)
            self.assertEqual(router2.observe('ops/used', 2), ('east', 1))
            self.assertEqual(dict(east2.snapshot().series)['ops/used'], 13)

            # Source-side new labels: node/new regular capacity (west is full),
            # api/new is an unselected moving-namespace label -> overflow;
            # node/health keeps accumulating on its original generation.
            self.assertEqual(router2.observe('node/new', 4), ('west', None))
            self.assertEqual(router2.observe('api/new', 6), ('west', None))
            self.assertEqual(router2.observe('node/health', 1), ('west', 3))
            west_snap = west2.snapshot()
            self.assertEqual(west_snap.overflow, 10)
            self.assertEqual(dict(west_snap.series)['node/health'], 11)

            # Page-read and acknowledge the frozen old frames: old values and
            # the original retirement detail are intact.
            west_rows = [row for page_rows, _cur in b.west_pages
                         for row in page_rows]
            east_rows = [row for page_rows, _cur in b.east_pages
                         for row in page_rows]
            west_by_label = {row[1]: row for row in west_rows}
            self.assertEqual(west_by_label['api/a'],
                             (1, 'api/a', 5, 'active'))
            self.assertEqual(west_by_label['api/b'],
                             (2, 'api/b', 2, 'active'))
            self.assertEqual(west_by_label['node/health'],
                             (3, 'node/health', 10, 'active'))
            self.assertEqual(west_by_label['node/zero'],
                             (5, 'node/zero', 0, 'active'))
            self.assertEqual(west_by_label['node/old'],
                             (4, 'node/old', 3, 'retired'))
            self.assertEqual(east_rows,
                             [(1, 'ops/used', 11, 'active')])
            self.assertEqual(west2.ack_scrape(b.west_fid), True)
            self.assertEqual(east2.ack_scrape(b.east_fid), True)

            # The two diagnostic windows report exactly the overflow weights
            # that actually entered the shared overflow.
            west_report = west2.close_overflow_window(1)
            east_report = east2.close_overflow_window(1)
            self.assertEqual(west_report['weight'], 10)
            self.assertEqual(east_report['weight'], 13)
            self.assertEqual(west_report['bounds']['node/new'][0], 4)
            self.assertEqual(west_report['bounds']['api/new'][0], 6)
            self.assertEqual(east_report['bounds']['ops/new'][0], 13)

            # The still-open move can be continued from this exact state.
            self.assertEqual(router2.move_status(),
                             (move_id, 'preparing', 1, 2))


class SwitchBranchTests(unittest.TestCase):
    def test_switch_cut_totals_generations_and_archive_gap(self):
        with TemporaryDirectory() as tmp:
            b = advance_to_halfway(tmp)
            r = b.r
            mid = b.move_id
            self.assertEqual(r.owner('api'), 'west')

            # Prepare the remaining item; the route is still published west.
            status = r.step_move(mid, 32)
            self.assertEqual(status, (mid, 'preparing', 2, 2))
            self.assertEqual(b.east2.preview_move(mid, 'api/b'), (2, 2))
            self.assertEqual(r.owner('api'), 'west')

            self.assertEqual(r.finish_move(mid), 'east')
            self.assertEqual(r.owner('api'), 'east')
            self.assertIsNone(r.move_status())
            for call in (lambda: r.step_move(mid),
                         lambda: r.finish_move(mid),
                         lambda: r.cancel_move(mid)):
                with self.assertRaises(MoveError) as caught:
                    call()
                self.assertEqual(caught.exception.reason, 'unknown_move')

            # Independent Counter handles verify the real ledgers.
            west_ind = Counter(b.west_path, WEST_LIMIT)
            east_ind = Counter(b.east_path, EAST_LIMIT)
            ws = west_ind.snapshot()
            es = east_ind.snapshot()
            w_series = dict(ws.series)
            e_series = dict(es.series)
            self.assertNotIn('api/a', w_series)
            self.assertNotIn('api/b', w_series)
            self.assertEqual(e_series['api/a'], 12)
            self.assertEqual(e_series['api/b'], 2)
            self.assertEqual(e_series['ops/used'], 13)
            self.assertEqual(w_series['node/health'], 11)
            self.assertEqual(w_series['node/zero'], 0)
            self.assertEqual(ws.retired, 3)   # node/old ending total stays west
            self.assertEqual(es.retired, 0)
            # Conservation across the two ledgers: 24 + 40 == 64.
            self.assertEqual(ws.total, 24)
            self.assertEqual(es.total, 40)
            self.assertEqual(ws.total + es.total, 64)

            # Each ledger's next frame skips exactly one frame id
            # (old frozen frames were id 1; the cut consumes id 2 as the
            # breakpoint, so the next real frame is id 3).
            w_fid2, w_ov2 = r.begin_scrape('west')
            e_fid2, e_ov2 = r.begin_scrape('east')
            self.assertEqual(w_fid2, b.west_fid + 2)
            self.assertEqual(e_fid2, b.east_fid + 2)
            w_new_pages = drain_frame(b.west2, w_fid2)
            e_new_pages = drain_frame(b.east2, e_fid2)
            w_rows = [row for page, _ in w_new_pages for row in page]
            e_rows = [row for page, _ in e_new_pages for row in page]
            w_gen = {label: gen for gen, label, _c, _s in w_rows}
            e_row = {label: (gen, count)
                     for gen, label, count, _state in e_rows}
            # Destination allocated its OWN new generations (east gen_seq had
            # ops/used=1): api/a -> 2, api/b -> 3, not the source gens 1/2.
            self.assertEqual(e_row['api/a'], (2, 12))
            self.assertEqual(e_row['api/b'], (3, 2))
            self.assertEqual(e_row['ops/used'], (1, 13))
            self.assertEqual(w_gen['node/health'], 3)
            self.assertEqual(w_ov2, 10)
            self.assertEqual(e_ov2, 13)

            # Archive: old frames at tick 1 (fid 1), post-cut frames at
            # tick 2 (fid 3) -> both sources have a physical frame-id gap, so
            # the cross-boundary api/a interval lacks continuous evidence.
            archive = MetricArchive(Path(tmp) / 'archive.db',
                                    sources=('west', 'east'))
            self.assertTrue(archive.ingest(
                'west', 1, b.west_fid, b.west_ov, iter(b.west_pages)))
            self.assertTrue(archive.ingest(
                'east', 1, b.east_fid, b.east_ov, iter(b.east_pages)))
            self.assertTrue(archive.ingest(
                'west', 2, w_fid2, w_ov2, iter(w_new_pages)))
            self.assertTrue(archive.ingest(
                'east', 2, e_fid2, e_ov2, iter(e_new_pages)))
            status, intervals = archive.check(
                'api/a', 1, 2, threshold=1, consecutive=1)
            self.assertEqual(intervals, ((2, 0, ('east', 'west')),))
            self.assertEqual(status, 'unknown')

            # Post-switch writes really land on east under the new generation
            # while west keeps receiving its own namespaces.
            self.assertEqual(r.observe('api/a', 1), ('east', 2))
            self.assertEqual(r.observe('node/health', 1), ('west', 3))
            self.assertEqual(
                dict(Counter(b.east_path, EAST_LIMIT).snapshot().series)
                ['api/a'], 13)
            self.assertEqual(
                dict(Counter(b.west_path, WEST_LIMIT).snapshot().series)
                ['node/health'], 12)


class CancelBranchTests(unittest.TestCase):
    def test_cancel_undo_preview_clear_slot_release_and_archive_delta(self):
        with TemporaryDirectory() as tmp:
            b = advance_to_halfway(tmp)
            r = b.r
            mid = b.move_id
            west, east = b.west2, b.east2

            # Cancel enters cancelling and keeps the same progress.
            self.assertEqual(r.cancel_move(mid),
                             (mid, 'cancelling', 1, 2))
            self.assertEqual(r.cancel_move(mid),
                             (mid, 'cancelling', 1, 2))

            # An observation after cancel still uses west + original gen and
            # the still-present preview follows the committed value 13.
            self.assertEqual(r.observe('api/a', 1), ('west', 1))
            self.assertEqual(east.preview_move(mid, 'api/a'), (1, 13))

            # The final cancel step undoes the sole prepared item in reverse
            # order, clears previews, releases the reservation and drops the
            # move; it returns None and move_status is None.
            self.assertIsNone(r.step_move(mid))
            self.assertIsNone(r.move_status())
            self.assertIsNone(east.preview_move(mid, 'api/a'))
            self.assertIsNone(east.preview_move(mid, 'api/b'))
            with self.assertRaises(MoveError) as caught:
                r.step_move(mid)
            self.assertEqual(caught.exception.reason, 'unknown_move')

            # West keeps the original generation and the full count 13.
            ws = west.snapshot()
            w_series = dict(ws.series)
            self.assertEqual(w_series['api/a'], 13)
            self.assertEqual(w_series['api/b'], 2)
            with west._db() as db:
                gen_a = db.execute(
                    'SELECT generation FROM counters WHERE label=?',
                    ('api/a',)).fetchone()[0]
            self.assertEqual(gen_a, 1)

            # East never received the batch; the earlier blocked 13 stays in
            # its overflow and ops/used is 13.
            es = east.snapshot()
            e_series = dict(es.series)
            self.assertNotIn('api/a', e_series)
            self.assertNotIn('api/b', e_series)
            self.assertEqual(e_series['ops/used'], 13)
            self.assertEqual(es.overflow, 13)

            # Reservation released: the previously overflow-only ops/new now
            # slots into east starting at exactly the new increment 3 under a
            # fresh east generation (2); the old 13 remains overflow.
            self.assertEqual(r.observe('ops/new', 3), ('east', 2))
            es2 = east.snapshot()
            self.assertEqual(dict(es2.series)['ops/new'], 3)
            self.assertEqual(es2.overflow, 13)
            with east._db() as db:
                new_gen = db.execute(
                    'SELECT generation FROM counters WHERE label=?',
                    ('ops/new',)).fetchone()[0]
            self.assertEqual(new_gen, 2)

            # Cancel leaves no frame breakpoint: west's next frame is exactly
            # fid old+1 and pairs continuously with the frozen old frame.
            w_fid2, w_ov2 = r.begin_scrape('west')
            e_fid2, e_ov2 = r.begin_scrape('east')
            self.assertEqual(w_fid2, b.west_fid + 1)
            self.assertEqual(e_fid2, b.east_fid + 1)
            w_new_pages = drain_frame(west, w_fid2)
            e_new_pages = drain_frame(east, e_fid2)

            archive = MetricArchive(Path(tmp) / 'archive.db',
                                    sources=('west', 'east'))
            archive.ingest('west', 1, b.west_fid, b.west_ov,
                           iter(b.west_pages))
            archive.ingest('east', 1, b.east_fid, b.east_ov,
                           iter(b.east_pages))
            archive.ingest('west', 2, w_fid2, w_ov2, iter(w_new_pages))
            archive.ingest('east', 2, e_fid2, e_ov2, iter(e_new_pages))

            status, intervals = archive.check(
                'api/a', 1, 2, threshold=8, consecutive=1)
            self.assertEqual(intervals, ((2, 8, ()),))
            self.assertEqual(status, 'breach')
            status9, intervals9 = archive.check(
                'api/a', 1, 2, threshold=9, consecutive=1)
            self.assertEqual(intervals9[0][1], 8)
            self.assertEqual(status9, 'clear')


class CapacityAndLimitTests(unittest.TestCase):
    def test_rejected_whole_batch_reservation_keeps_free_slot_for_normal(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            source = Counter(d / 'src.db', 3)
            source.observe('mv/a', 1)
            source.observe('mv/b', 2)
            destination = Counter(d / 'dst.db', 2)  # one occupied, one free
            destination.observe('keep/x', 7)
            router = RoutedCounter(
                d / 'r.db', shards={'src': source, 'dst': destination},
                routes={'mv': 'src', 'keep': 'dst'})

            with self.assertRaises(MoveError) as caught:
                router.begin_move('mv', 'dst')
            self.assertEqual(caught.exception.reason, 'no_capacity')
            self.assertIsNone(router.move_status())
            self.assertEqual(router.owner('mv'), 'src')
            # No reservation was taken: the single empty slot admits the
            # destination's own new label immediately.
            self.assertEqual(router.observe('keep/new', 5), ('dst', 2))
            snap = destination.snapshot()
            self.assertEqual(dict(snap.series),
                             {'keep/x': 7, 'keep/new': 5})
            self.assertEqual(snap.overflow, 0)

    def test_exact_fit_reservation_blocks_new_label_until_cancel(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            source = Counter(d / 'src.db', 2)
            source.observe('mv/a', 9)            # batch of exactly one
            destination = Counter(d / 'dst.db', 2)
            destination.observe('keep/x', 7)     # exactly one free slot
            router = RoutedCounter(
                d / 'r.db', shards={'src': source, 'dst': destination},
                routes={'mv': 'src', 'keep': 'dst'})

            mid = router.begin_move('mv', 'dst')  # fits the single free slot
            self.assertEqual(router.step_move(mid),
                             (mid, 'preparing', 1, 1))
            # The hold reserves the slot for the batch: keep/new spills.
            self.assertEqual(router.observe('keep/new', 4), ('dst', None))
            self.assertEqual(destination.snapshot().overflow, 4)
            # Existing labels still accumulate.
            self.assertEqual(router.observe('keep/x', 1), ('dst', 1))

            router.cancel_move(mid)
            self.assertIsNone(router.step_move(mid))
            # Slot released: keep/new is admitted from its own +3 only.
            self.assertEqual(router.observe('keep/new', 3), ('dst', 2))
            snap = destination.snapshot()
            self.assertEqual(dict(snap.series)['keep/new'], 3)
            self.assertEqual(dict(snap.series)['keep/x'], 8)
            self.assertEqual(snap.overflow, 4)
            self.assertEqual(dict(source.snapshot().series)['mv/a'], 9)

    def test_too_many_members_rejects_before_any_change(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            source = Counter(d / 'src.db', MOVE_MAX_MEMBERS + 44)
            for i in range(MOVE_MAX_MEMBERS + 1):
                source.observe('api/l%03d' % i, 1)
            destination = Counter(d / 'dst.db', 4)
            destination.observe('ops/x', 1)
            router = RoutedCounter(
                d / 'r.db', shards={'src': source, 'dst': destination},
                routes={'api': 'src', 'ops': 'dst'})

            with self.assertRaises(MoveError) as caught:
                router.begin_move('api', 'dst')
            self.assertEqual(caught.exception.reason, 'too_many_members')
            self.assertIsNone(router.move_status())
            with destination._db() as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM move_slot_holds'
                               ).fetchone()[0], 0)
            self.assertEqual(destination.snapshot().overflow, 0)

    def test_sequence_exhausted_leaves_move_in_flight_and_cancellable(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            source = Counter(d / 'src.db', 4)
            source.observe('api/a', 1)
            destination = Counter(d / 'dst.db', 3)
            destination.observe('ops/x', 1)
            router = RoutedCounter(
                d / 'r.db', shards={'src': source, 'dst': destination},
                routes={'api': 'src', 'ops': 'dst'})
            mid = router.begin_move('api', 'dst')
            self.assertEqual(router.step_move(mid),
                             (mid, 'preparing', 1, 1))

            # Frame sequences sit one id below the ceiling: the cut's skip
            # plus the following real frame cannot both be allocated.
            for db_path in (d / 'src.db', d / 'dst.db'):
                conn = sqlite3.connect(db_path)
                try:
                    conn.execute(
                        "UPDATE meta SET value=? WHERE key='frame_seq'",
                        (MAX_COUNT - 1,))
                    conn.commit()
                finally:
                    conn.close()

            with self.assertRaises(MoveError) as caught:
                router.finish_move(mid)
            self.assertEqual(caught.exception.reason, 'sequence_exhausted')
            self.assertEqual(router.move_status(),
                             (mid, 'preparing', 1, 1))
            # Nothing was cut: source label and target preview survive.
            self.assertEqual(dict(source.snapshot().series)['api/a'], 1)
            self.assertEqual(destination.preview_move(mid, 'api/a'),
                             (1, 1))

            router.cancel_move(mid)
            self.assertIsNone(router.step_move(mid))
            self.assertIsNone(router.move_status())

    def test_target_generation_exhaustion_also_rejected(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            source = Counter(d / 'src.db', 4)
            source.observe('api/a', 1)
            destination = Counter(d / 'dst.db', 3)
            destination.observe('ops/x', 1)
            router = RoutedCounter(
                d / 'r.db', shards={'src': source, 'dst': destination},
                routes={'api': 'src', 'ops': 'dst'})
            mid = router.begin_move('api', 'dst')
            router.step_move(mid)
            conn = sqlite3.connect(d / 'dst.db')
            try:
                conn.execute(
                    "UPDATE meta SET value=? WHERE key='gen_seq'",
                    (MAX_COUNT,))
                conn.commit()
            finally:
                conn.close()
            with self.assertRaises(MoveError) as caught:
                router.finish_move(mid)
            self.assertEqual(caught.exception.reason, 'sequence_exhausted')


class ConcurrencyTests(unittest.TestCase):
    def test_concurrent_observes_allocate_distinct_generations(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            west = Counter(d / 'west.db', 128)
            east = Counter(d / 'east.db', 4)
            router = RoutedCounter(
                d / 'router.db', shards={'west': west, 'east': east},
                routes={'t': 'west', 'e': 'east'})

            def hit(index):
                return router.observe('t/l%03d' % index, index + 1)

            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(hit, range(64)))

            snap = west.snapshot()
            self.assertEqual(len(snap.series), 64)
            self.assertEqual(sum(count for _label, count in snap.series),
                             sum(range(1, 65)))
            self.assertTrue(all(shard == 'west' and gen is not None
                                for shard, gen in results))
            self.assertEqual(sorted(gen for _shard, gen in results),
                             list(range(1, 65)))


class StepOrderAndCancelOrderTests(unittest.TestCase):
    def test_prepare_byte_order_pagination_and_cancel_reverse_undo(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            source = Counter(d / 'src.db', 8)
            for i in range(5):
                source.observe('ord/c%d' % i, i + 1)  # c0..c4 byte order
            destination = Counter(d / 'dst.db', 8)
            destination.observe('keep/x', 1)
            router = RoutedCounter(
                d / 'r.db', shards={'src': source, 'dst': destination},
                routes={'ord': 'src', 'keep': 'dst'})
            mid = router.begin_move('ord', 'dst')
            self.assertEqual(router.move_status(),
                             (mid, 'preparing', 0, 5))

            # First step prepares exactly the first 2 in UTF-8 byte order.
            self.assertEqual(router.step_move(mid, 2),
                             (mid, 'preparing', 2, 5))
            for label, ready in (('ord/c0', True), ('ord/c1', True),
                                 ('ord/c2', False), ('ord/c3', False),
                                 ('ord/c4', False)):
                preview = destination.preview_move(mid, label)
                self.assertEqual(preview is not None, ready, label)

            # Reopen and continue: order is stable, next two are c2, c3.
            source2 = Counter(d / 'src.db', 8)
            dest2 = Counter(d / 'dst.db', 8)
            router2 = RoutedCounter(
                d / 'r.db', shards={'src': source2, 'dst': dest2},
                routes={'ord': 'src', 'keep': 'dst'})
            self.assertEqual(router2.step_move(mid, 2),
                             (mid, 'preparing', 4, 5))
            self.assertIsNotNone(dest2.preview_move(mid, 'ord/c2'))
            self.assertIsNotNone(dest2.preview_move(mid, 'ord/c3'))
            self.assertIsNone(dest2.preview_move(mid, 'ord/c4'))
            self.assertEqual(router2.step_move(mid, 32),
                             (mid, 'preparing', 5, 5))
            self.assertIsNotNone(dest2.preview_move(mid, 'ord/c4'))

            # Cancel and undo in reverse preparation order, two per step.
            self.assertEqual(router2.cancel_move(mid),
                             (mid, 'cancelling', 5, 5))
            self.assertEqual(router2.step_move(mid, 2),
                             (mid, 'cancelling', 3, 5))
            # Reverse order: c4 then c3 are gone; c0,c1,c2 remain.
            self.assertIsNone(dest2.preview_move(mid, 'ord/c4'))
            self.assertIsNone(dest2.preview_move(mid, 'ord/c3'))
            for label in ('ord/c0', 'ord/c1', 'ord/c2'):
                self.assertIsNotNone(dest2.preview_move(mid, label))
            self.assertEqual(router2.step_move(mid, 2),
                             (mid, 'cancelling', 1, 5))
            self.assertIsNone(dest2.preview_move(mid, 'ord/c2'))
            self.assertIsNone(dest2.preview_move(mid, 'ord/c1'))
            self.assertIsNotNone(dest2.preview_move(mid, 'ord/c0'))

            # Final step undoes c0, releases the hold and drops the move.
            self.assertIsNone(router2.step_move(mid, 2))
            self.assertIsNone(router2.move_status())
            for i in range(5):
                self.assertIsNone(dest2.preview_move(mid, 'ord/c%d' % i))
            with dest2._db() as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM move_slot_holds'
                               ).fetchone()[0], 0)
            # Source counts/generations are untouched.
            snap = source2.snapshot()
            self.assertEqual(dict(snap.series)['ord/c0'], 1)
            self.assertEqual(dict(snap.series)['ord/c4'], 5)

    def test_cancel_with_zero_prepared_first_step_is_final_and_frees_slot(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            source = Counter(d / 'src.db', 2)
            source.observe('mv/a', 1)
            destination = Counter(d / 'dst.db', 2)  # one free slot
            destination.observe('keep/x', 7)
            router = RoutedCounter(
                d / 'r.db', shards={'src': source, 'dst': destination},
                routes={'mv': 'src', 'keep': 'dst'})
            mid = router.begin_move('mv', 'dst')
            # No step_move preparation at all: cancel then the first step is
            # already the final step and must return None.
            self.assertEqual(router.cancel_move(mid),
                             (mid, 'cancelling', 0, 1))
            self.assertIsNone(router.step_move(mid))
            self.assertIsNone(router.move_status())
            # The reservation (whole batch of 1) is released, so the free
            # slot serves a normal destination label.
            self.assertEqual(router.observe('keep/new', 3), ('dst', 2))
            self.assertEqual(dict(destination.snapshot().series)['keep/new'],
                             3)


class FinishCrashResumeTests(unittest.TestCase):
    def _two_label_world(self, tmp):
        d = Path(tmp)
        source = Counter(d / 'src.db', 4)
        source.observe('api/a', 5)
        source.observe('api/b', 2)
        destination = Counter(d / 'dst.db', 3)
        destination.observe('ops/x', 11)
        router = RoutedCounter(
            d / 'r.db', shards={'src': source, 'dst': destination},
            routes={'api': 'src', 'ops': 'dst'})
        mid = router.begin_move('api', 'dst')
        self.assertEqual(router.step_move(mid),
                         (mid, 'preparing', 2, 2))
        return d, source, destination, router, mid

    def test_finish_resumes_after_both_cut_markers_committed(self):
        with TemporaryDirectory() as tmp:
            d, source, destination, router, mid = self._two_label_world(tmp)
            # Simulate a process exit after both shard cuts committed but
            # before the router published the route and deleted the move.
            snapshot = router._cut_source(source, mid, ['api/a', 'api/b'])
            router._cut_destination(destination, mid, snapshot)
            with source._db() as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM counters').fetchone()[0],
                    0)
            with destination._db() as db:
                rows = dict((label, (gen, count)) for gen, label, count in
                            db.execute(
                                'SELECT generation, label, count FROM counters'
                            ))
            self.assertEqual(rows['api/a'], (2, 5))
            self.assertEqual(rows['api/b'], (3, 2))
            self.assertEqual(rows['ops/x'], (1, 11))

            # Re-calling finish in a fresh router handle resumes idempotently.
            source2 = Counter(d / 'src.db', 4)
            dest2 = Counter(d / 'dst.db', 3)
            router2 = RoutedCounter(
                d / 'r.db', shards={'src': source2, 'dst': dest2},
                routes={'api': 'src', 'ops': 'dst'})
            self.assertEqual(router2.finish_move(mid), 'dst')
            self.assertEqual(router2.owner('api'), 'dst')
            self.assertIsNone(router2.move_status())

            # No duplicate generations/rows from the resumed saga.
            snap = dest2.snapshot()
            self.assertEqual(dict(snap.series)['api/a'], 5)
            self.assertEqual(dict(snap.series)['api/b'], 2)
            self.assertEqual(snap.total, 5 + 2 + 11)
            with dest2._db() as db:
                gens = [r[0] for r in db.execute(
                    'SELECT generation FROM counters ORDER BY label')]
                self.assertEqual(sorted(gens), [1, 2, 3])
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM router_move_cuts'
                               ).fetchone()[0], 0)
            with source2._db() as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM counters').fetchone()[0],
                    0)
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM router_move_cuts'
                               ).fetchone()[0], 0)

    def test_finish_resumes_after_source_cut_only(self):
        with TemporaryDirectory() as tmp:
            d, source, destination, router, mid = self._two_label_world(tmp)
            # Crash window: source cut committed (labels deleted + marker with
            # captured counts), destination cut never ran.
            snapshot = router._cut_source(source, mid, ['api/a', 'api/b'])
            self.assertEqual(set(snapshot), {'api/a', 'api/b'})

            router2 = RoutedCounter(
                d / 'r.db',
                shards={'src': Counter(d / 'src.db', 4),
                        'dst': Counter(d / 'dst.db', 3)},
                routes={'api': 'src', 'ops': 'dst'})
            self.assertEqual(router2.finish_move(mid), 'dst')
            dest_snap = Counter(d / 'dst.db', 3).snapshot()
            self.assertEqual(dict(dest_snap.series)['api/a'], 5)
            self.assertEqual(dict(dest_snap.series)['api/b'], 2)
            self.assertEqual(dict(dest_snap.series)['ops/x'], 11)
            self.assertEqual(router2.owner('api'), 'dst')


if __name__ == '__main__':
    unittest.main(verbosity=2)
