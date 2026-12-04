"""Contract tests for the persistent two-ledger spool (cardinality.MetricSpool).

The three acceptance scenarios from the task are mirrored here:

1. Window=2 with two two-slot targets: seq 2 arrives first and both ledgers
   stop at a gap; duplicate/conflict/outside-window handling; seq 1's last
   observation saturates ``edge`` so the whole packet rolls back while
   ``global`` independently delivers through seq 2.
2. A real child process parks inside ``after_apply`` for global seq 1; the
   parent verifies the packet is visible, an independent process adds to
   global and another producer enqueues; the child is killed and two
   processes continue concurrently exactly once.  Rotations, crash-stable
   receipts (including retired generations), release credit, identity
   conflict and the global handoff frozen/closed transitions are covered.
3. A zero-slot, window=2 run: 16 warm-up packets then 192 packets of 32
   128-byte labels each, all delivered, receipted and released; the byte
   growth of the three databases during the sustained phase is at most
   128 KiB and released rows are gone.

Short Chinese status lines print values obtained from the real calls.
"""

import json
import multiprocessing as mp
import os
import sqlite3
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

from cardinality import (
    MAX_COUNT,
    Counter,
    MetricSpool,
    SpoolError,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def read_all_pages(store, frame_id, page_size=64):
    rows = []
    cursor = None
    while True:
        page, next_after = store.read_scrape(frame_id, after=cursor,
                                             limit=page_size)
        rows.extend(page)
        if next_after is None:
            return rows
        cursor = next_after


def diag_weight(path, window_id=1):
    with sqlite3.connect(path) as db:
        row = db.execute(
            'SELECT weight FROM diag_windows WHERE window_id=?',
            (window_id,)).fetchone()
    return int(row[0]) if row is not None else None


def diag_label_counts(path, window_id=1):
    with sqlite3.connect(path) as db:
        return dict(db.execute(
            'SELECT label, count FROM diag_window_labels WHERE window_id=?',
            (window_id,)).fetchall())


def raw_spool_receipt(spool_path, destination, producer, seq):
    """Read one destination's persisted receipt directly (crash evidence)."""
    with sqlite3.connect(spool_path) as db:
        row = db.execute(
            'SELECT receipt FROM spool_receipts WHERE destination=? '
            'AND producer=? AND seq=?',
            (destination, producer, seq)).fetchone()
    if row is None:
        return None
    return tuple((label, generation)
                 for label, generation in json.loads(row[0]))


def directory_bytes(directory):
    return sum(p.stat().st_size for p in Path(directory).rglob('*')
               if p.is_file())


def make_128_label(index):
    prefix = 'L%04d-' % index
    return prefix + 'z' * (128 - len(prefix))


def world_config(tmpdir, *, producers=('node-a', 'node-b'), window=2):
    """Paths and the constructor configuration for the acceptance world."""
    tmp = Path(tmpdir)
    return {
        'spool': str(tmp / 'spool.db'),
        'edge': (str(tmp / 'edge.db'), 2),
        'global': (str(tmp / 'global.db'), 2),
        'handoff_to': (str(tmp / 'handoff-to.db'), 4),
        'edge_other': (str(tmp / 'edge-other.db'), 2),
        'producers': tuple(producers),
        'window': window,
    }


def open_world_counters(cfg):
    return {
        'edge': Counter(cfg['edge'][0], cfg['edge'][1]),
        'global': Counter(cfg['global'][0], cfg['global'][1]),
    }


def open_world_spool(cfg, counters=None):
    if counters is None:
        counters = open_world_counters(cfg)
    destinations = {'edge': counters['edge'], 'global': counters['global']}
    return MetricSpool(cfg['spool'], destinations=destinations,
                       producers=cfg['producers'], window=cfg['window'])


# ---------------------------------------------------------------------------
# Module-level child-process workers (reachable by fork children).
# ---------------------------------------------------------------------------

def _parking_drain_worker(cfg, park, gate, out_queue):
    """Drain global/node-a; park inside after_apply for seq 1.

    The parent synchronizes on ``park`` and then SIGKILLs this process while
    it is blocked in ``gate.wait``.  The gate is never posted by the parent:
    posting it and killing in the wake-up race can leave the Event's internal
    semaphore held by the killed child and deadlock a later ``set()``.  The
    long timeout is only a safety net for an orphaned child.
    """
    try:
        destinations = {
            name: Counter(spec[0], spec[1])
            for name, spec in (('edge', cfg['edge']),
                               ('global', cfg['global']))
        }
        spool = MetricSpool(cfg['spool'], destinations=destinations,
                            producers=tuple(cfg['producers']),
                            window=cfg['window'])

        def after_apply(destination, producer, seq):
            if destination == 'global' and producer == 'node-a' and seq == 1:
                park.set()
                gate.wait(300)

        result = spool.drain('global', 'node-a', after_apply=after_apply)
        out_queue.put(('drain_result', result))
    except BaseException as exc:  # noqa: BLE001 - report to parent
        out_queue.put(('worker_error', repr(exc)))
        raise


def _concurrent_drain_worker(cfg, start, ready, events):
    """Continue draining global/node-a concurrently behind a start gate."""
    try:
        destinations = {
            name: Counter(spec[0], spec[1])
            for name, spec in (('edge', cfg['edge']),
                               ('global', cfg['global']))
        }
        spool = MetricSpool(cfg['spool'], destinations=destinations,
                            producers=tuple(cfg['producers']),
                            window=cfg['window'])
        ready.set()
        start.wait(60)

        def after_apply(destination, producer, seq):
            events.put(('cb', os.getpid(), destination, producer, seq))

        result = spool.drain('global', 'node-a', limit=32,
                             after_apply=after_apply)
        events.put(('result', os.getpid(), result))
    except BaseException as exc:  # noqa: BLE001
        events.put(('error', os.getpid(), repr(exc)))
        raise


def _independent_observe_worker(path, limit, label, increment, done, queue):
    """Independent process adding one observation directly to a target."""
    try:
        store = Counter(path, limit)
        returned = store.observe(label, increment)
        done.set()
        queue.put(('observe_ok', returned))
    except BaseException as exc:  # noqa: BLE001
        queue.put(('observe_error', repr(exc)))
        done.set()
        raise


def _handoff_park_worker(source_path, target_path, park, proceed, queue):
    """Run global.handoff_to and park inside before_apply at the freeze."""
    try:
        source = Counter(source_path, 2)
        target = Counter(target_path, 4)

        def before_apply():
            park.set()
            proceed.wait(60)

        applied = source.handoff_to(target, before_apply=before_apply)
        queue.put(('handoff_done', applied))
    except BaseException as exc:  # noqa: BLE001
        queue.put(('handoff_error', repr(exc)))
        raise


# ---------------------------------------------------------------------------
# Fast validation and protocol unit tests.
# ---------------------------------------------------------------------------

class SpoolValidationTests(unittest.TestCase):
    def test_constructor_parameter_validation(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            e = Counter(d / 'edge.db', 2)
            g = Counter(d / 'global.db', 2)
            good = {'edge': e, 'global': g}

            for bad_window in (0, 33, -1, True, False, 1.0, '2', None):
                with self.assertRaises(ValueError):
                    MetricSpool(d / 'spool.db', destinations=good,
                                producers=('p',), window=bad_window)

            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db', destinations={'edge': e},
                            producers=('p',))
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db', destinations=[('edge', e),
                                                           ('global', g)],
                            producers=('p',))
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db',
                            destinations={'edge': e, 'global': g, 'third': e},
                            producers=('p',))
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db',
                            destinations={'edge': object(), 'global': g},
                            producers=('p',))
            # Same file under two names is rejected.
            same = Counter(d / 'same.db', 2)
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db',
                            destinations={'edge': same, 'global': same},
                            producers=('p',))
            # Spool file must be a third, distinct file.
            with self.assertRaises(ValueError):
                MetricSpool(str(d / 'edge.db'), destinations=good,
                            producers=('p',))
            # Name length rule is 1..32 UTF-8 bytes for both name classes.
            long_name = '名' * 11  # 33 UTF-8 bytes
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db',
                            destinations={long_name: e, 'global': g},
                            producers=('p',))
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db', destinations=good,
                            producers=(long_name,))
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db', destinations=good,
                            producers=('',))
            # Producer roster bounds and distinctness.
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db', destinations=good, producers=())
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db', destinations=good,
                            producers=tuple('p%d' % i for i in range(9)))
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db', destinations=good,
                            producers=('p', 'p'))
            # Target quota band.
            big = Counter(d / 'big.db', 16385)
            with self.assertRaises(ValueError):
                MetricSpool(d / 'spool.db',
                            destinations={'edge': big, 'global': g},
                            producers=('p',))

            # A valid construction works and accepts list/tuple roster order.
            spool = MetricSpool(d / 'spool.db', destinations=good,
                                producers=['p1', 'p2'], window=1)
            self.assertEqual(spool.window, 1)

    def test_put_and_drain_parameter_validation(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            cfg = world_config(d)
            counters = open_world_counters(cfg)
            spool = open_world_spool(cfg, counters)
            obs = (('ok', 1),)

            with self.assertRaises(ValueError):
                spool.put('nobody', 1, obs)
            for bad_seq in (0, -1, True, False, 1.0, '1', None):
                with self.assertRaises(ValueError):
                    spool.put('node-a', bad_seq, obs)
            for bad_obs in ((), [('ok',)], (('ok', 0),), (('ok', -1),),
                            (('ok', True),), (('', 1),),
                            (('x' * 129, 1),), (('ok', 1),) * 33,
                            'not-a-packet', (('ok',),)):
                with self.assertRaises(ValueError):
                    spool.put('node-a', 1, bad_obs)

            spool.put('node-a', 1, obs)
            with self.assertRaises(ValueError):
                spool.drain('nobody', 'node-a')
            with self.assertRaises(ValueError):
                spool.drain('edge', 'nobody')
            for bad_limit in (0, 33, True, False, 1.0, '32'):
                with self.assertRaises(ValueError):
                    spool.drain('edge', 'node-a', limit=bad_limit)
            with self.assertRaises(ValueError):
                spool.drain('edge', 'node-a', after_apply=42)
            with self.assertRaises(ValueError):
                spool.progress('nobody')
            with self.assertRaises(ValueError):
                spool.receipt('node-a', 0)
            with self.assertRaises(ValueError):
                spool.release('node-a', True)

    def test_reopen_requires_matching_configuration(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            cfg = world_config(d, producers=('node-a',), window=2)
            counters = open_world_counters(cfg)
            spool = open_world_spool(cfg, counters)
            spool.put('node-a', 1, (('ok', 1),))

            # Different window.
            with self.assertRaises(ValueError):
                MetricSpool(cfg['spool'], destinations=open_world_counters(cfg),
                            producers=('node-a',), window=3)
            # Different producer set.
            with self.assertRaises(ValueError):
                MetricSpool(cfg['spool'], destinations=open_world_counters(cfg),
                            producers=('node-b',), window=2)
            # Different destination name set.
            with self.assertRaises(ValueError):
                MetricSpool(cfg['spool'],
                            destinations={'edge': Counter(cfg['edge'][0], 2),
                                          'other': Counter(cfg['global'][0], 2)},
                            producers=('node-a',), window=2)
            # Order may vary; reopening works with swapped orders.
            reopened = MetricSpool(
                cfg['spool'],
                destinations={'global': Counter(cfg['global'][0], 2),
                              'edge': Counter(cfg['edge'][0], 2)},
                producers=('node-a',), window=2)
            self.assertEqual(reopened.progress('node-a'),
                             {'released': 0,
                              'applied': {'edge': 0, 'global': 0}})

            # Same destination name bound to a different physical library.
            replacement = Counter(cfg['edge_other'][0], 2)
            with self.assertRaises(SpoolError) as caught:
                MetricSpool(cfg['spool'],
                            destinations={'edge': replacement,
                                          'global': Counter(cfg['global'][0], 2)},
                            producers=('node-a',), window=2)
            self.assertEqual(caught.exception.reason, 'target_conflict')

            # A fresh spool path cannot adopt a target already served.
            with self.assertRaises(SpoolError) as caught2:
                MetricSpool(str(d / 'second-spool.db'),
                            destinations={'edge': Counter(cfg['edge'][0], 2),
                                          'global': Counter(cfg['global'][0], 2)},
                            producers=('node-a',), window=2)
            self.assertEqual(caught2.exception.reason, 'target_conflict')


class SpoolWindowAndReceiptTests(unittest.TestCase):
    def test_window_duplicate_conflict_released_and_producer_independence(self):
        with TemporaryDirectory() as tmp:
            cfg = world_config(tmp, producers=('a', 'b'), window=2)
            counters = open_world_counters(cfg)
            spool = open_world_spool(cfg, counters)

            self.assertEqual(spool.put('a', 2, (('x', 1),)), 'queued')
            self.assertEqual(spool.put('a', 2, (('x', 1),)), 'duplicate')
            with self.assertRaises(SpoolError) as c:
                spool.put('a', 2, (('x', 2),))
            self.assertEqual(c.exception.reason, 'packet_conflict')
            with self.assertRaises(SpoolError) as c:
                spool.put('a', 3, (('x', 1),))
            self.assertEqual(c.exception.reason, 'outside_window')
            # Earlier seq arrives later and occupies its own slot.
            self.assertEqual(spool.put('a', 1, (('x', 1),)), 'queued')
            # Window is per producer: b has its own full credit.
            self.assertEqual(spool.put('b', 1, (('y', 1),)), 'queued')
            self.assertEqual(spool.put('b', 2, (('y', 1),)), 'queued')
            with self.assertRaises(SpoolError) as c:
                spool.put('b', 3, (('y', 1),))
            self.assertEqual(c.exception.reason, 'outside_window')

            # Receipts are pending until both targets commit.
            with self.assertRaises(SpoolError) as c:
                spool.receipt('a', 1)
            self.assertEqual(c.exception.reason, 'pending')

            te, be = spool.drain('edge', 'a')
            self.assertEqual((te, be), (2, 'gap'))
            tg, bg = spool.drain('global', 'a')
            self.assertEqual((tg, bg), (2, 'gap'))
            rc = spool.receipt('a', 1)
            self.assertEqual(rc['edge'], (('x', 1),))
            self.assertEqual(rc['global'], (('x', 1),))
            # New labels with two slots each were admitted under generations.
            self.assertEqual(dict(counters['edge'].snapshot().series),
                             {'x': 2})  # seq1 + seq2 each add 1
            self.assertEqual(counters['edge'].snapshot().series[0][1], 2)

            # release requires both targets; release through 1 only needs 1.
            self.assertEqual(spool.release('a', 1), 1)
            # Credit advances: seq3 now fits (range 2..3).
            self.assertEqual(spool.put('a', 3, (('z', 1),)), 'queued')
            # Replaying release and resending the released seq are idempotent.
            self.assertEqual(spool.release('a', 1), 1)
            self.assertEqual(spool.put('a', 1, (('x', 999),)), 'released')
            with self.assertRaises(SpoolError) as c:
                spool.receipt('a', 1)
            self.assertEqual(c.exception.reason, 'released')
            # seq2 receipt survives the prefix release.
            self.assertEqual(spool.receipt('a', 2)['edge'], (('x', 1),))

            # release beyond both applied positions is refused without state
            # change: a is at applied 2 on both; asking 3 fails.
            with self.assertRaises(SpoolError) as c:
                spool.release('a', 3)
            self.assertEqual(c.exception.reason, 'not_delivered')
            self.assertEqual(spool.progress('a')['released'], 1)

    def test_missing_next_packet_never_skips_and_other_destination_continues(self):
        with TemporaryDirectory() as tmp:
            cfg = world_config(tmp, producers=('p',), window=4)
            counters = open_world_counters(cfg)
            spool = open_world_spool(cfg, counters)
            spool.put('p', 2, (('a', 1),))
            self.assertEqual(spool.drain('edge', 'p'), (0, 'gap'))
            # global has the same gap, but later cached packets stay buffered.
            self.assertEqual(spool.drain('global', 'p'), (0, 'gap'))
            spool.put('p', 1, (('a', 1),))
            self.assertEqual(spool.drain('edge', 'p', limit=1), (1, None))
            # limit=1 stopped after seq1; seq2 is still the next for edge.
            self.assertEqual(spool.drain('edge', 'p'), (2, 'gap'))
            self.assertEqual(spool.drain('global', 'p'), (2, 'gap'))

    def test_packet_atomic_on_count_ceiling_with_diagnostics_rollback(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            edge = Counter(d / 'edge.db', 2)
            edge.observe('ok', 10)
            edge.observe('stuck', MAX_COUNT - 1)
            edge.open_overflow_window(1, capacity=4)
            spool = MetricSpool(d / 'spool.db',
                                destinations={'edge': edge,
                                              'global': Counter(d / 'g.db', 2)},
                                producers=('p',), window=2)
            packet = (('ok', 3), ('spill', 4), ('stuck', 2))
            spool.put('p', 1, packet)
            through, blocked = spool.drain('edge', 'p')
            self.assertEqual((through, blocked), (0, 'count_overflow'))
            snap = edge.snapshot()
            self.assertEqual(snap.series,
                             (('ok', 10), ('stuck', MAX_COUNT - 1)))
            self.assertEqual(snap.overflow, 0)
            self.assertEqual(diag_weight(d / 'edge.db'), 0)
            self.assertEqual(diag_label_counts(d / 'edge.db'), {})
            # Retry after repairing the target (rotate the saturated label
            # out) applies the whole packet and feeds the window exactly once.
            edge.rotate('stuck', 'stuck-tmp')
            through, blocked = spool.drain('edge', 'p')
            self.assertEqual((through, blocked), (1, 'gap'))
            snap = edge.snapshot()
            self.assertEqual(dict(snap.series),
                             {'ok': 13, 'stuck-tmp': 0})
            self.assertEqual(snap.overflow, 6)
            self.assertEqual(diag_weight(d / 'edge.db'), 6)
            self.assertEqual(diag_label_counts(d / 'edge.db'),
                             {'spill': '4', 'stuck': '2'})
            # The second destination commits the same packet independently,
            # so the bilateral receipt is available.
            self.assertEqual(spool.drain('global', 'p'), (1, 'gap'))
            rc = spool.receipt('p', 1)
            self.assertEqual(rc['edge'],
                             (('ok', 1), ('spill', None), ('stuck', None)))
            self.assertEqual(rc['global'],
                             (('ok', 1), ('spill', 2), ('stuck', None)))

    def test_default_window_and_callback_exception_propagates_without_refire(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            edge = Counter(d / 'edge.db', 2)
            glob = Counter(d / 'global.db', 2)
            # window defaults to 16.
            spool = MetricSpool(d / 'spool.db',
                                destinations={'edge': edge, 'global': glob},
                                producers=('p',))
            self.assertEqual(spool.window, 16)
            for seq in range(1, 17):
                self.assertEqual(spool.put('p', seq, (('hot', 1),)),
                                 'queued')
            with self.assertRaises(SpoolError) as caught:
                spool.put('p', 17, (('hot', 1),))
            self.assertEqual(caught.exception.reason, 'outside_window')

            boom = RuntimeError('callback boom')

            def bad_callback(destination, producer, seq):
                raise boom

            # The callback exception propagates as the original exception;
            # seq 1's commit is already durable in the target and spool.
            with self.assertRaises(RuntimeError) as raised:
                spool.drain('global', 'p', after_apply=bad_callback)
            self.assertIs(raised.exception, boom)
            self.assertEqual(spool.progress('p')['applied']['global'], 1)

            events = []

            def recording_callback(destination, producer, seq):
                events.append(seq)

            # Retry: seq 1 is skipped (already committed); the callback runs
            # only for the newly applied seq 2..16, never refiring seq 1.
            through, blocked = spool.drain(
                'global', 'p', limit=32, after_apply=recording_callback)
            self.assertEqual((through, blocked), (16, 'gap'))
            self.assertEqual(events, list(range(2, 17)))
            self.assertEqual(dict(glob.snapshot().series), {'hot': 16})

            self.assertEqual(spool.drain('edge', 'p'), (16, 'gap'))
            self.assertEqual(spool.receipt('p', 1)['global'], (('hot', 1),))
            # Reopening keeps the committed position and the receipt.
            reopened = MetricSpool(
                d / 'spool.db',
                destinations={'edge': Counter(d / 'edge.db', 2),
                              'global': Counter(d / 'global.db', 2)},
                producers=('p',))
            self.assertEqual(reopened.progress('p')['applied'],
                             {'edge': 16, 'global': 16})
            self.assertEqual(reopened.receipt('p', 16)['global'],
                             (('hot', 1),))


# ---------------------------------------------------------------------------
# Acceptance 1 (in-process): out-of-order seq 2, gap on both ledgers,
# duplicate/conflict/window rejections, one-sided count overflow and the
# independent global delivery through seq 2.
# ---------------------------------------------------------------------------

class AcceptanceOneScenarioTests(unittest.TestCase):
    def test_out_of_order_gap_and_one_sided_overflow(self):
        with TemporaryDirectory() as tmp:
            cfg = world_config(tmp, producers=('node-a',), window=2)
            d = Path(tmp)
            edge = Counter(cfg['edge'][0], 2)
            edge.observe('ok', 10)
            edge.observe('stuck', MAX_COUNT - 1)
            glob = Counter(cfg['global'][0], 2)
            glob.observe('ok', 20)
            glob.observe('stuck', 30)
            edge.open_overflow_window(1, capacity=4)
            glob.open_overflow_window(1, capacity=4)
            spool = MetricSpool(cfg['spool'],
                                destinations={'edge': edge, 'global': glob},
                                producers=('node-a',), window=2)

            print('\n[验收1] 窗口=2，edge/global 各 2 槽；node-a 先送序号 2')
            self.assertEqual(spool.put('node-a', 2, (('ok', 7),)), 'queued')
            te, be = spool.drain('edge', 'node-a')
            tg, bg = spool.drain('global', 'node-a')
            print('[验收1] 缺包：edge drain -> (%s, %s)；global drain -> (%s, %s)'
                  % (te, be, tg, bg))
            self.assertEqual((te, be), (0, 'gap'))
            self.assertEqual((tg, bg), (0, 'gap'))

            dup = spool.put('node-a', 2, (('ok', 7),))
            print('[验收1] 相同包重投 -> %s（待处理量不增加）' % dup)
            self.assertEqual(dup, 'duplicate')
            with self.assertRaises(SpoolError) as caught:
                spool.put('node-a', 2, (('ok', 8),))
            print('[验收1] 同序号不同内容 -> SpoolError(%s)'
                  % caught.exception.reason)
            self.assertEqual(caught.exception.reason, 'packet_conflict')
            with self.assertRaises(SpoolError) as caught:
                spool.put('node-a', 3, (('ok', 1),))
            print('[验收1] 序号 3 暂无信用 -> SpoolError(%s)'
                  % caught.exception.reason)
            self.assertEqual(caught.exception.reason, 'outside_window')

            packet1 = (('ok', 3), ('spill', 4), ('stuck', 2))
            self.assertEqual(spool.put('node-a', 1, packet1), 'queued')

            te, be = spool.drain('edge', 'node-a')
            edge_snap = edge.snapshot()
            edge_w = diag_weight(cfg['edge'][0])
            print('[验收1] edge 投递序号1 -> (%s, %s)；回滚后 '
                  'ok=%d stuck=%d overflow=%d 诊断权重=%d'
                  % (te, be, dict(edge_snap.series)['ok'],
                     dict(edge_snap.series)['stuck'], edge_snap.overflow,
                     edge_w))
            self.assertEqual((te, be), (0, 'count_overflow'))
            self.assertEqual(dict(edge_snap.series),
                             {'ok': 10, 'stuck': MAX_COUNT - 1})
            self.assertEqual(edge_snap.overflow, 0)
            self.assertEqual(edge_w, 0)

            tg, bg = spool.drain('global', 'node-a')
            glob_snap = glob.snapshot()
            glob_w = diag_weight(cfg['global'][0])
            print('[验收1] global 独立投递到序号 2 -> (%s, %s)；'
                  'ok=%d stuck=%d overflow=%d 诊断权重=%d'
                  % (tg, bg, dict(glob_snap.series)['ok'],
                     dict(glob_snap.series)['stuck'], glob_snap.overflow,
                     glob_w))
            self.assertEqual((tg, bg), (2, 'gap'))
            self.assertEqual(dict(glob_snap.series),
                             {'ok': 30, 'stuck': 32})
            self.assertEqual(glob_snap.overflow, 4)
            self.assertEqual(glob_w, 4)

            progress = spool.progress('node-a')
            print('[验收1] 进度 %s；双边未释放时序号 3 入队结果：'
                  % progress, end='')
            self.assertEqual(progress,
                             {'released': 0,
                              'applied': {'edge': 0, 'global': 2}})
            with self.assertRaises(SpoolError) as caught:
                spool.put('node-a', 3, (('ok', 1),))
            print('SpoolError(%s)' % caught.exception.reason)
            self.assertEqual(caught.exception.reason, 'outside_window')


class ConcurrentDrainExactlyOnceTests(unittest.TestCase):
    """Two threads draining the same target/producer apply the packet once."""

    def test_concurrent_drainers_apply_once_and_fire_callback_once(self):
        with TemporaryDirectory() as tmp:
            cfg = world_config(tmp, producers=('p',), window=2)
            counters = open_world_counters(cfg)
            spool = open_world_spool(cfg, counters)
            spool.put('p', 1, (('hot', 5),))
            barrier = threading.Barrier(2, timeout=10)
            callbacks = []
            callback_lock = threading.Lock()

            def drain_one():
                own = MetricSpool(cfg['spool'],
                                  destinations={
                                      'edge': Counter(cfg['edge'][0], 2),
                                      'global': Counter(cfg['global'][0], 2)},
                                  producers=('p',), window=2)
                barrier.wait()

                def after_apply(destination, producer, seq):
                    with callback_lock:
                        callbacks.append((destination, seq))

                return own.drain('global', 'p', after_apply=after_apply)

            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(lambda _: drain_one(), range(2)))
            self.assertEqual(sorted(results), [(1, 'gap'), (1, 'gap')])
            self.assertEqual(callbacks, [('global', 1)])
            self.assertEqual(
                dict(counters['global'].snapshot().series), {'hot': 5})
            with sqlite3.connect(cfg['global'][0]) as db:
                self.assertEqual(db.execute(
                    'SELECT COUNT(*) FROM spool_delivery_markers').fetchone()[0],
                    1)


# ---------------------------------------------------------------------------
# Acceptance 2: cross-process parked callback, kill and concurrent recovery,
# rotations, durable receipts across generations, release credit, identity
# conflict, and the global handoff frozen/closed transitions.
# ---------------------------------------------------------------------------

class AcceptanceTwoCrossProcessTests(unittest.TestCase):
    def test_crash_callback_recovery_receipts_release_conflict_handoff(self):
        ctx = mp.get_context('fork')
        with TemporaryDirectory() as tmp:
            cfg = world_config(tmp, producers=('node-a', 'node-b'), window=2)
            d = Path(tmp)

            edge = Counter(cfg['edge'][0], 2)
            edge.observe('ok', 10)
            edge.observe('stuck', MAX_COUNT - 1)
            glob = Counter(cfg['global'][0], 2)
            glob.observe('ok', 20)
            glob.observe('stuck', 30)
            edge.open_overflow_window(1, capacity=4)
            glob.open_overflow_window(1, capacity=4)
            spool = open_world_spool(cfg, {'edge': edge, 'global': glob})

            # --- Acceptance-1 prelude in the shared narrative world --------
            self.assertEqual(spool.put('node-a', 2, (('ok', 7),)), 'queued')
            self.assertEqual(spool.drain('edge', 'node-a'), (0, 'gap'))
            self.assertEqual(spool.drain('global', 'node-a'), (0, 'gap'))
            self.assertEqual(spool.put('node-a', 2, (('ok', 7),)),
                             'duplicate')
            with self.assertRaises(SpoolError) as caught:
                spool.put('node-a', 2, (('ok', 8),))
            self.assertEqual(caught.exception.reason, 'packet_conflict')
            with self.assertRaises(SpoolError) as caught:
                spool.put('node-a', 3, (('ok', 1),))
            self.assertEqual(caught.exception.reason, 'outside_window')

            packet1 = (('ok', 3), ('spill', 4), ('stuck', 2))
            self.assertEqual(spool.put('node-a', 1, packet1), 'queued')
            self.assertEqual(spool.drain('edge', 'node-a'),
                             (0, 'count_overflow'))
            self.assertEqual(diag_weight(cfg['edge'][0]), 0)

            # The edge scrape frame is frozen BEFORE the recovery rotation;
            # it must keep serving the original values afterwards.
            edge_frame_id, edge_frame_overflow = edge.begin_scrape()
            self.assertEqual(edge_frame_overflow, 0)

            # --- Global seq 1 delivered by an independent parked process ----
            park = ctx.Event()
            gate = ctx.Event()  # never posted: the child parks until killed
            park_queue = ctx.Queue()
            parked = ctx.Process(
                target=_parking_drain_worker,
                args=(cfg, park, gate, park_queue))
            parked.start()
            try:
                self.assertTrue(park.wait(20), 'parked after_apply never ran')

                # Sync point: global seq 1 is fully committed and visible.
                visible = Counter(cfg['global'][0], 2).snapshot()
                self.assertEqual(dict(visible.series),
                                 {'ok': 23, 'stuck': 32})
                self.assertEqual(visible.overflow, 4)
                print('\n[验收2] 回调停住：独立连接已见 global 整包 '
                      'ok=23 stuck=32 overflow=4')

                # An independent process adds ok+1 directly to global.
                writer_done = ctx.Event()
                writer_queue = ctx.Queue()
                writer = ctx.Process(
                    target=_independent_observe_worker,
                    args=(cfg['global'][0], 2, 'ok', 1,
                          writer_done, writer_queue))
                writer.start()
                try:
                    self.assertTrue(writer_done.wait(20),
                                    'independent writer hung')
                    self.assertEqual(writer_queue.get(timeout=10),
                                     ('observe_ok', 'ok'))
                    writer.join(15)
                    self.assertEqual(writer.exitcode, 0)
                finally:
                    if writer.is_alive():
                        writer.terminate()
                        writer.join(5)
                self.assertEqual(
                    dict(Counter(cfg['global'][0], 2).snapshot().series)['ok'],
                    24)
                print('[验收2] 另一进程直接给 global.ok +1 -> ok=24')

                # Another producer enqueues into the spool while the callback
                # is parked; the callback holds no lock.
                enqueue_result = spool.put('node-b', 1, (('b-label', 1),))
                self.assertEqual(enqueue_result, 'queued')
                print('[验收2] 回调停住期间另一生产者 node-b 入队 -> %s'
                      % enqueue_result)

                # End the process that has not received its drain receipt.
                # It is blocked in the gate wait with the Event's condition
                # lock already released, so SIGKILL leaves no lock behind.
                self.assertTrue(parked.is_alive())
                parked.kill()
                parked.join(15)
                self.assertFalse(parked.is_alive())
            finally:
                if parked.is_alive():
                    parked.kill()
                    parked.join(15)
                park_queue.close()

            # Reopen the spool in a fresh handle: global is at seq 1 and the
            # receipt the killed process persisted before its callback is
            # still there.  Edge has not retried seq 1 yet, so the bilateral
            # receipt API correctly reports pending.
            recovered = open_world_spool(cfg)
            progress_after_exit = recovered.progress('node-a')
            global_receipt_after_kill = raw_spool_receipt(
                cfg['spool'], 'global', 'node-a', 1)
            print('[验收2] 进程退出重开：两个目标进度 %s'
                  % progress_after_exit['applied'])
            print('[验收2] 退出前已持久化的 global 序号1 回执：%s'
                  % (global_receipt_after_kill,))
            self.assertEqual(progress_after_exit['released'], 0)
            self.assertEqual(progress_after_exit['applied'],
                             {'edge': 0, 'global': 1})
            self.assertEqual(global_receipt_after_kill,
                             (('ok', 1), ('spill', None), ('stuck', 2)))
            with self.assertRaises(SpoolError) as caught:
                recovered.receipt('node-a', 1)
            self.assertEqual(caught.exception.reason, 'pending')

            # --- Two processes continue the global drain concurrently ------
            start = ctx.Event()
            readies = [ctx.Event(), ctx.Event()]
            events = ctx.Queue()
            drainers = [
                ctx.Process(target=_concurrent_drain_worker,
                            args=(cfg, start, readies[i], events))
                for i in range(2)
            ]
            try:
                for proc in drainers:
                    proc.start()
                for ready in readies:
                    self.assertTrue(ready.wait(20), 'drainer failed to start')
                start.set()

                messages = []
                results = []
                deadlines = 0
                while len(results) < 2 and deadlines < 200:
                    try:
                        msg = events.get(timeout=1)
                    except Exception:  # queue.Empty
                        deadlines += 1
                        continue
                    messages.append(msg)
                    if msg[0] == 'result':
                        results.append(msg[2])
                    elif msg[0] == 'error':
                        self.fail('concurrent drainer error: %r' % (msg,))
                self.assertEqual(len(results), 2,
                                 'both drainers must report: %r' % messages)
                for proc in drainers:
                    proc.join(20)
                    self.assertEqual(proc.exitcode, 0)
                callbacks = [m for m in messages if m[0] == 'cb']
                cb_seqs = sorted((m[2], m[4]) for m in callbacks)
                print('[验收2] 两个接续进程返回 %s；回调事件 %s'
                      % (results, cb_seqs))
                self.assertEqual(sorted(results), [(2, 'gap'), (2, 'gap')])
                # Seq 1's callback belonged to the killed process and must not
                # refire; seq 2 is applied exactly once -> one callback.
                self.assertEqual(cb_seqs, [('global', 2)])
            finally:
                for proc in drainers:
                    if proc.is_alive():
                        proc.terminate()
                        proc.join(5)
                events.close()

            final_global = Counter(cfg['global'][0], 2).snapshot()
            self.assertEqual(dict(final_global.series),
                             {'ok': 31, 'stuck': 32})
            self.assertEqual(final_global.overflow, 4)
            print('[验收2] 并发接续后 global：ok=%d stuck=%d overflow=%d'
                  % (dict(final_global.series)['ok'],
                     dict(final_global.series)['stuck'],
                     final_global.overflow))

            # --- Rotate global ok out and re-admit the same name -----------
            old_ok_generation = sqlite3.connect(cfg['global'][0]).execute(
                "SELECT generation FROM counters WHERE label='ok'").fetchone()[0]
            self.assertEqual(old_ok_generation, 1)
            gen_ok_tmp = glob.rotate('ok', 'ok-tmp')   # incoming ok-tmp -> gen 3
            gen_new_ok = glob.rotate('ok-tmp', 'ok')  # re-admitted ok -> gen 4
            self.assertEqual(gen_ok_tmp, 3)
            self.assertEqual(gen_new_ok, 4)
            # Settle the global retirement backlog with a frame + ack so the
            # existing handoff entry point is allowed to freeze the source.
            gframe, _ = glob.begin_scrape()
            grows = read_all_pages(glob, gframe)
            self.assertTrue(glob.ack_scrape(gframe))
            self.assertTrue(any(row[1] == 'ok' and row[3] == 'retired'
                                for row in grows))

            # --- Edge: rotate stuck out, retry the original packet --------
            edge.rotate('stuck', 'stuck-tmp')
            edge_result = recovered.drain('edge', 'node-a')
            edge_snap = edge.snapshot()
            edge_report_weight = diag_weight(cfg['edge'][0])
            edge_labels = diag_label_counts(cfg['edge'][0])
            print('[验收2] edge 轮换 stuck 后重试 -> %s；ok=%d overflow=%d '
                  '诊断权重=%d 标签=%s'
                  % (edge_result, dict(edge_snap.series)['ok'],
                     edge_snap.overflow, edge_report_weight, edge_labels))
            self.assertEqual(edge_result, (2, 'gap'))
            self.assertEqual(dict(edge_snap.series),
                             {'ok': 20, 'stuck-tmp': 0})
            self.assertEqual(edge_snap.overflow, 6)
            self.assertEqual(edge_report_weight, 6)
            self.assertEqual(edge_labels, {'spill': '4', 'stuck': '2'})

            # The frame opened before the recovery still shows the old ledger.
            old_frame_rows = read_all_pages(edge, edge_frame_id)
            self.assertEqual(old_frame_rows, [
                (1, 'ok', 10, 'active'),
                (2, 'stuck', MAX_COUNT - 1, 'active'),
            ])
            print('[验收2] 恢复前打开的采集帧仍见原值：%s'
                  % [(r[1], r[2]) for r in old_frame_rows])

            # --- Receipts preserve the actual generations at apply time ----
            receipt1 = recovered.receipt('node-a', 1)
            receipt2 = recovered.receipt('node-a', 2)
            self.assertEqual(receipt1, {
                'edge': (('ok', 1), ('spill', None), ('stuck', None)),
                'global': (('ok', 1), ('spill', None), ('stuck', 2)),
            })
            self.assertEqual(receipt2, {
                'edge': (('ok', 1),),
                'global': (('ok', 1),),
            })
            # The old global ok generation is no longer active (current ok is
            # gen_new_ok), but the receipt still records generation 1.
            current_global_ok_gen = dict(
                sqlite3.connect(cfg['global'][0]).execute(
                    "SELECT label, generation FROM counters").fetchall())
            self.assertEqual(current_global_ok_gen['ok'], gen_new_ok)
            self.assertNotEqual(current_global_ok_gen['ok'], 1)
            print('[验收2] 回执保留旧代次：global 序号1 ok 代次=1（当前 ok '
                  '代次=%d）；序号2 回执=%s'
                  % (gen_new_ok, receipt2['global']))

            # The producer durably saves the receipts before releasing.
            saved_receipts = {
                str(seq): {
                    dest: [[label, gen] for label, gen in pairs]
                    for dest, pairs in recovered.receipt('node-a', seq).items()
                }
                for seq in (1, 2)
            }
            (d / 'producer-receipts.json').write_text(
                json.dumps(saved_receipts, ensure_ascii=False))
            self.assertTrue((d / 'producer-receipts.json').exists())

            # Both sides delivered but release not called: seq 3 still refused.
            with self.assertRaises(SpoolError) as caught:
                recovered.put('node-a', 3, (('ok', 9),))
            self.assertEqual(caught.exception.reason, 'outside_window')
            print('[验收2] 双边已投递但未释放：序号3 入队 -> SpoolError(%s)'
                  % caught.exception.reason)

            # Reopen again (order may vary), confirm the saved receipts, then
            # release prefix 1 and only now allow seq 3.
            reopened = MetricSpool(
                cfg['spool'],
                destinations={'global': Counter(cfg['global'][0], 2),
                              'edge': Counter(cfg['edge'][0], 2)},
                producers=('node-b', 'node-a'), window=2)
            self.assertEqual(reopened.receipt('node-a', 1), receipt1)
            released_pos = reopened.release('node-a', 1)
            self.assertEqual(released_pos, 1)
            self.assertEqual(reopened.release('node-a', 1), 1)  # replay
            self.assertEqual(reopened.put('node-a', 1, packet1), 'released')
            seq3_result = reopened.put('node-a', 3, (('ok', 9),))
            print('[验收2] 重开确认回执并释放序号1（返回位置=%d，重放=%d）；'
                  '已释放序号1重投=%s；序号3 入队=%s'
                  % (released_pos, reopened.release('node-a', 1),
                     reopened.put('node-a', 1, packet1), seq3_result))
            self.assertEqual(seq3_result, 'queued')
            with self.assertRaises(SpoolError) as caught:
                reopened.receipt('node-a', 1)
            self.assertEqual(caught.exception.reason, 'released')
            # Seq 2 is unreleased and its receipt remains readable.
            self.assertEqual(reopened.receipt('node-a', 2), receipt2)
            self.assertEqual(reopened.progress('node-a'),
                             {'released': 1,
                              'applied': {'edge': 2, 'global': 2}})

            # Same name, different physical target library -> identity reject.
            replacement_edge = Counter(cfg['edge_other'][0], 2)
            with self.assertRaises(SpoolError) as caught:
                MetricSpool(cfg['spool'],
                            destinations={'edge': replacement_edge,
                                          'global': Counter(cfg['global'][0], 2)},
                            producers=('node-a', 'node-b'), window=2)
            self.assertEqual(caught.exception.reason, 'target_conflict')
            print('[验收2] 同名 edge 换成另一个库 -> SpoolError(target_conflict)')

            # --- Global handoff: frozen then closed; seq 3 stops accordingly
            ho_park = ctx.Event()
            ho_proceed = ctx.Event()
            ho_queue = ctx.Queue()
            ho_child = ctx.Process(
                target=_handoff_park_worker,
                args=(cfg['global'][0], cfg['handoff_to'][0],
                      ho_park, ho_proceed, ho_queue))
            ho_child.start()
            ho_completed = False
            try:
                self.assertTrue(ho_park.wait(20), 'handoff freeze never parked')
                frozen_through, frozen_blocked = reopened.drain(
                    'global', 'node-a')
                print('[验收2] global 封存后投递序号3 -> (%s, %s)'
                      % (frozen_through, frozen_blocked))
                self.assertEqual((frozen_through, frozen_blocked),
                                 (2, 'source_frozen'))

                ho_proceed.set()
                msg = ho_queue.get(timeout=40)
                self.assertEqual(msg[0], 'handoff_done', msg)
                self.assertTrue(msg[1])
                ho_child.join(20)
                self.assertEqual(ho_child.exitcode, 0)
                ho_completed = True
            finally:
                if not ho_completed and ho_child.is_alive():
                    # A failed sync: release the parked callback's gate is not
                    # needed; terminate the child and let its 60s wait be
                    # abandoned with the process.
                    ho_child.terminate()
                    ho_child.join(5)
                ho_queue.close()

            closed_through, closed_blocked = reopened.drain('global', 'node-a')
            print('[验收2] global 停用后投递序号3 -> (%s, %s)'
                  % (closed_through, closed_blocked))
            self.assertEqual((closed_through, closed_blocked),
                             (2, 'source_closed'))

            # The unreleased seq 2 receipt is still readable after closure.
            seq2_after = reopened.receipt('node-a', 2)
            self.assertEqual(seq2_after['global'], (('ok', 1),))
            print('[验收2] global 停用后未释放序号2 回执仍可读：global=%s'
                  % (seq2_after['global'],))

            # The decommissioned global ledger stays readable and the handoff
            # target absorbed its final values exactly once.
            self.assertEqual(
                dict(Counter(cfg['global'][0], 2).snapshot().series),
                {'ok': 0, 'stuck': 32})
            ho_snap = Counter(cfg['handoff_to'][0], 4).snapshot()
            self.assertEqual(dict(ho_snap.series),
                             {'ok': 0, 'stuck': 32})
            self.assertEqual(ho_snap.overflow, 4)
            with sqlite3.connect(cfg['handoff_to'][0]) as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM handoff_inflows')
                    .fetchone()[0], 1)
            print('[验收2] handoff 目标已吸收 global 终值 '
                  'series=%s overflow=%d retired=%s（inflow 标记 1 条）'
                  % (ho_snap.series, ho_snap.overflow, ho_snap.retired))


# ---------------------------------------------------------------------------
# Acceptance 3: bounded persistent space under a long sustained run.
# ---------------------------------------------------------------------------

class SpoolDiskBudgetTests(unittest.TestCase):
    def test_208_packets_32x128b_released_growth_within_128kiB(self):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            cfg = {
                'spool': str(d / 'spool.db'),
                'edge': (str(d / 'edge.db'), 0),
                'global': (str(d / 'global.db'), 0),
            }
            edge = Counter(cfg['edge'][0], 0)
            glob = Counter(cfg['global'][0], 0)
            spool = MetricSpool(cfg['spool'],
                                destinations={'edge': edge, 'global': glob},
                                producers=('p',), window=2)

            labels = tuple(make_128_label(i) for i in range(32))
            self.assertTrue(all(len(label.encode('utf-8')) == 128
                                for label in labels))
            observations = tuple((label, 1) for label in labels)

            bytes_after_setup = directory_bytes(d)

            def run_cycle(base):
                s1, s2 = base + 1, base + 2
                self.assertEqual(spool.put('p', s1, observations), 'queued')
                self.assertEqual(spool.put('p', s2, observations), 'queued')
                te, be = spool.drain('edge', 'p')
                tg, bg = spool.drain('global', 'p')
                self.assertEqual((te, be), (s2, 'gap'))
                self.assertEqual((tg, bg), (s2, 'gap'))
                receipt = spool.receipt('p', s1)
                self.assertEqual(len(receipt['edge']), 32)
                self.assertEqual(receipt['edge'][0], (labels[0], None))
                self.assertEqual(receipt['global'][-1], (labels[-1], None))
                self.assertEqual(spool.release('p', s2), s2)

            # Warm-up: 16 packets = 8 window cycles.
            for cycle_index in range(8):
                run_cycle(cycle_index * 2)
            bytes_after_warmup = directory_bytes(d)
            sizes_warmup = {p.name: p.stat().st_size
                            for p in d.rglob('*') if p.is_file()}

            # Sustained phase: another 192 packets = 96 cycles.
            for cycle_index in range(96):
                run_cycle(16 + cycle_index * 2)
            bytes_end = directory_bytes(d)
            sizes_end = {p.name: p.stat().st_size
                         for p in d.rglob('*') if p.is_file()}
            growth = bytes_end - bytes_after_warmup
            workload_growth = bytes_end - bytes_after_setup
            print('\n[验收3] 建库后字节=%d；预热16包后=%d %s；'
                  '再完成192包后=%d %s'
                  % (bytes_after_setup, bytes_after_warmup, sizes_warmup,
                     bytes_end, sizes_end))
            print('[验收3] 192 包持续阶段三库净增 = %d 字节 (%.2f KiB)；'
                  '含预热在内的投递工作负载净增 = %d 字节 (%.2f KiB)，'
                  '预算 128 KiB'
                  % (growth, growth / 1024,
                     workload_growth, workload_growth / 1024))
            self.assertLessEqual(growth, 128 * 1024,
                                 'released packets accumulated on disk')
            # Even counting the first warm-up cycles (marker/receipt page
            # high-water marks), the spool workload itself stays in budget.
            self.assertLessEqual(workload_growth, 128 * 1024,
                                 'spool workload grew the three databases '
                                 'beyond the 128 KiB net budget')

            # Business positions and counts are exact.
            self.assertEqual(spool.progress('p'),
                             {'released': 208,
                              'applied': {'edge': 208, 'global': 208}})
            self.assertEqual(edge.snapshot().overflow, 208 * 32)
            self.assertEqual(glob.snapshot().overflow, 208 * 32)

            # No historical packet, receipt or marker rows remain.
            with sqlite3.connect(cfg['spool']) as db:
                self.assertEqual(db.execute(
                    'SELECT COUNT(*) FROM spool_packets').fetchone()[0], 0)
                self.assertEqual(db.execute(
                    'SELECT COUNT(*) FROM spool_receipts').fetchone()[0], 0)
                self.assertEqual(db.execute(
                    'SELECT released FROM spool_state').fetchone()[0], 208)
            for path in (cfg['edge'][0], cfg['global'][0]):
                with sqlite3.connect(path) as db:
                    self.assertEqual(db.execute(
                        'SELECT COUNT(*) FROM spool_delivery_markers')
                        .fetchone()[0], 0)

            # Reopen confirms the released position persists and the files
            # do not grow merely by reopening.
            reopened = MetricSpool(cfg['spool'],
                                   destinations={'edge': Counter(
                                       cfg['edge'][0], 0),
                                       'global': Counter(cfg['global'][0], 0)},
                                   producers=('p',), window=2)
            self.assertEqual(reopened.progress('p')['released'], 208)
            self.assertEqual(reopened.put('p', 208, observations),
                             'released')
            bytes_after_reopen = directory_bytes(d)
            self.assertEqual(bytes_after_reopen, bytes_end)
            print('[验收3] 重开后释放位置=208，重投已释放包=%s；'
                  '重开后目录字节=%d（无增长）'
                  % (reopened.put('p', 208, observations),
                     bytes_after_reopen))


if __name__ == '__main__':
    unittest.main(verbosity=2)



# ThreadPoolExecutor import kept local to keep the worker section dependency
# light; imported here for the test above.
from concurrent.futures import ThreadPoolExecutor  # noqa: E402

