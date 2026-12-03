"""Contract tests for source decommission handoffs (Counter.handoff_to).

The two acceptance crash scenarios run real child processes with
multiprocessing Event/Barrier synchronization points (no sleep-based blocking
inference): the handoff child is force-killed either inside ``before_apply``
(target not yet applied, source frozen) or inside ``after_apply`` (target fully
applied, source not yet closed).  Retries after the kill then converge to the
same business result, applying the target merge at most once.

Short Chinese status lines print the values actually observed at the two kill
points, the target totals before/after, and the recovery after a ceiling
rejection.
"""

import multiprocessing as mp
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from cardinality import (
    MAX_COUNT,
    TARGET_INFLOW_LIMIT,
    Counter,
    HandoffError,
    Snapshot,
)


# ---------------------------------------------------------------------------
# Shared fixture builders (identical inputs for both crash positions).
# ---------------------------------------------------------------------------

def build_source(path):
    """api=5, alpha=3, beta=4, zulu=7, overflow=11, retired=MAX_COUNT+9.

    The arbitrary-precision retired total (two already-released retired rows,
    beyond any int64 single value) is inserted directly as ledger history, the
    same way a long-lived collector's accumulated retired table looks.
    """
    store = Counter(path, 4)
    for label, count in (('api', 5), ('alpha', 3), ('beta', 4), ('zulu', 7)):
        store.observe(label, count)
    store.observe('overflow-label', 11)  # no free slot -> shared overflow
    with sqlite3.connect(path) as db:
        db.execute('INSERT INTO retired (generation, label, end_count, released) '
                   'VALUES (?, ?, ?, 1)', (101, 'old-a', MAX_COUNT))
        db.execute("INSERT INTO retired (generation, label, end_count, released) "
                   "VALUES (102, 'old-b', 9, 1)")
    return Counter(path, 4)


def build_target(path):
    """Three slots, currently api=13 and front=2, overflow=0."""
    target = Counter(path, 3)
    target.observe('api', 13)
    target.observe('front', 2)
    return target


def assert_source_writes_rejected(test, path, reason):
    store = Counter(path, 4)
    for call in (lambda: store.observe('api', 1),
                 lambda: store.begin_scrape(),
                 lambda: store.rotate('api', 'other')):
        with test.assertRaises(HandoffError) as caught:
            call()
        test.assertEqual(caught.exception.reason, reason)


# ---------------------------------------------------------------------------
# Module-level child-process workers (reachable by fork children).
# ---------------------------------------------------------------------------

def _handoff_before_worker(source_path, target_path, park, proceed, out_queue):
    """Freeze the source, then park inside before_apply until killed/released."""
    try:
        source = Counter(source_path, 4)
        target = Counter(target_path, 3)

        def before_apply():
            park.set()
            proceed.wait(60)

        result = source.handoff_to(target, before_apply=before_apply)
        out_queue.put(('done', result))
    except BaseException as exc:  # noqa: BLE001 - report everything to parent
        out_queue.put(('error', repr(exc)))


def _handoff_after_worker(source_path, target_path, park, proceed, out_queue):
    """Apply the target merge, then park inside after_apply until killed."""
    try:
        source = Counter(source_path, 4)
        target = Counter(target_path, 3)

        def after_apply():
            park.set()
            proceed.wait(60)

        result = source.handoff_to(target, after_apply=after_apply)
        out_queue.put(('done', result))
    except BaseException as exc:  # noqa: BLE001
        out_queue.put(('error', repr(exc)))


def _retry_worker(source_path, target_path, start, ready, out_queue):
    """Replay the same (source, target) handoff behind a shared start gate."""
    try:
        source = Counter(source_path, 4)
        target = Counter(target_path, 3)
        ready.set()
        start.wait(60)
        result = source.handoff_to(target)
        out_queue.put(('retry', result))
    except BaseException as exc:  # noqa: BLE001
        out_queue.put(('error', repr(exc)))


def _conflict_worker(source_path, other_target_path, start, out_queue):
    """Try to hand the same frozen source to a different target."""
    try:
        source = Counter(source_path, 4)
        other = Counter(other_target_path, 3)
        start.wait(60)
        source.handoff_to(other)
        out_queue.put(('conflict', 'no-error'))
    except HandoffError as exc:
        out_queue.put(('conflict', exc.reason))
    except BaseException as exc:  # noqa: BLE001
        out_queue.put(('error', repr(exc)))


class HandoffCrashPositionTests(unittest.TestCase):
    """Acceptance 1: force-kill at before_apply and at after_apply."""

    def test_kill_in_before_apply_then_two_concurrent_retries_apply_once(self):
        ctx = mp.get_context('fork')
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            source_path = tmpdir / 'source.db'
            target_path = tmpdir / 'target.db'
            other_path = tmpdir / 'other-target.db'
            build_source(source_path)
            build_target(target_path)
            build_target(other_path)

            park = ctx.Event()
            proceed = ctx.Event()
            queue = ctx.Queue()
            child = ctx.Process(
                target=_handoff_before_worker,
                args=(str(source_path), str(target_path), park, proceed, queue))
            conflict = None
            try:
                child.start()
                self.assertTrue(park.wait(15), 'before_apply never parked')

                # Sync point: freeze is durable, target merge has not started.
                target = Counter(target_path, 3)
                self.assertEqual(
                    target.snapshot(),
                    Snapshot((('api', 13), ('front', 2)), 0))
                print('\n[退场点1 before_apply] 目标入账前 total=%d'
                      % target.snapshot().total)

                # The frozen source rejects writes even through a handle that
                # was already open in another process.
                assert_source_writes_rejected(self, source_path, 'source_frozen')

                # An independent process can still count on the target.
                independent = Counter(target_path, 3)
                self.assertEqual(independent.observe('api', 4), 'api')
                self.assertEqual(dict(target.snapshot().series)['api'], 17)
                print('[退场点1 before_apply] 独立进程给目标 api+4 后 total=%d'
                      % target.snapshot().total)

                # A parallel handoff toward a different target is refused with
                # target_conflict and changes neither database.
                conflict_start = ctx.Event()
                conflict_queue = ctx.Queue()
                conflict = ctx.Process(
                    target=_conflict_worker,
                    args=(str(source_path), str(other_path),
                          conflict_start, conflict_queue))
                conflict.start()
                conflict_start.set()
                self.assertEqual(conflict_queue.get(timeout=15),
                                 ('conflict', 'target_conflict'))
                conflict.join(10)
                self.assertEqual(conflict.exitcode, 0)
                self.assertEqual(
                    Counter(other_path, 3).snapshot(),
                    Snapshot((('api', 13), ('front', 2)), 0))

                # Force-kill the parked handoff process.  The release event is
                # signalled *before* the kill: a named semaphore inherited by
                # forked descendants must not be posted from the parent after a
                # child is force-killed.  The parked child is still terminated
                # before it can act on the release.
                self.assertTrue(child.is_alive())
                proceed.set()
                child.kill()
                child.join(10)
                self.assertFalse(child.is_alive())
            finally:
                if child.is_alive():
                    proceed.set()
                    child.kill()
                    child.join(10)
                if conflict is not None and conflict.is_alive():
                    conflict.terminate()
                    conflict.join(5)

            # Two processes retry the same target concurrently behind one gate.
            start = ctx.Event()
            retry_queue = ctx.Queue()
            readies = [ctx.Event(), ctx.Event()]
            retriers = [
                ctx.Process(target=_retry_worker,
                            args=(str(source_path), str(target_path),
                                  start, readies[i], retry_queue))
                for i in range(2)
            ]
            try:
                for process in retriers:
                    process.start()
                for ready in readies:
                    self.assertTrue(ready.wait(15))
                start.set()
                results = sorted(retry_queue.get(timeout=20)[1]
                                 for _ in range(2))
                for process in retriers:
                    process.join(15)
                    self.assertEqual(process.exitcode, 0)
            finally:
                for process in retriers:
                    if process.is_alive():
                        process.terminate()
                        process.join(5)
                retry_queue.close()

            # Exactly one caller applied; the other only observed the result.
            self.assertEqual(results, [False, True])

            final_target = Counter(target_path, 3)
            snap = final_target.snapshot()
            # api: 13 (original) + 4 (independent) + 5 (source) = 22.
            self.assertEqual(dict(snap.series),
                             {'api': 22, 'front': 2, 'alpha': 3})
            # beta and zulu did not fit the last remaining slot -> overflow.
            self.assertEqual(snap.overflow, 11 + 4 + 7)
            self.assertEqual(snap.retired, MAX_COUNT + 9)
            self.assertEqual(snap.total, MAX_COUNT + 58)
            print('[退场点1 重试后] 目标 total=%d（仅入账一次，返回值一真一假）'
                  % snap.total)

            # One inflow marker only.
            with sqlite3.connect(target_path) as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM handoff_inflows')
                    .fetchone()[0], 1)

            # The source is now closed: still readable, permanently unwritable.
            source = Counter(source_path, 4)
            self.assertEqual(
                source.snapshot(),
                Snapshot((('alpha', 3), ('api', 5), ('beta', 4), ('zulu', 7)),
                         11, MAX_COUNT + 9))
            assert_source_writes_rejected(self, source_path, 'source_closed')

    def test_kill_in_after_apply_then_replay_is_false_and_values_hold(self):
        ctx = mp.get_context('fork')
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            source_path = tmpdir / 'source.db'
            target_path = tmpdir / 'target.db'
            build_source(source_path)
            build_target(target_path)

            park = ctx.Event()
            proceed = ctx.Event()
            queue = ctx.Queue()
            child = ctx.Process(
                target=_handoff_after_worker,
                args=(str(source_path), str(target_path), park, proceed, queue))
            try:
                child.start()
                self.assertTrue(park.wait(15), 'after_apply never parked')

                # Sync point: the target merge is fully committed and visible
                # from an independent connection; the source is still frozen.
                target = Counter(target_path, 3)
                snap = target.snapshot()
                self.assertEqual(dict(snap.series),
                                 {'api': 18, 'front': 2, 'alpha': 3})
                self.assertEqual(snap.overflow, 22)
                self.assertEqual(snap.retired, MAX_COUNT + 9)
                self.assertEqual(snap.total, MAX_COUNT + 54)
                print('\n[退场点2 after_apply] 独立连接已见完整入账 total=%d'
                      % snap.total)
                assert_source_writes_rejected(self, source_path, 'source_frozen')

                # Kill before the handoff call could return / close the source.
                self.assertTrue(child.is_alive())
                proceed.set()
                child.kill()
                child.join(10)
            finally:
                if child.is_alive():
                    proceed.set()
                    child.kill()
                    child.join(10)

            # Reopen and replay: already applied -> False, nothing changes.
            source = Counter(source_path, 4)
            target = Counter(target_path, 3)
            before = target.snapshot()
            self.assertFalse(source.handoff_to(target))
            self.assertEqual(target.snapshot(), before)
            print('[退场点2 重开重试] 返回 False，目标 total 保持=%d'
                  % target.snapshot().total)

            # Source close-out has now completed and persists across reopen.
            assert_source_writes_rejected(self, source_path, 'source_closed')
            reopened_source = Counter(source_path, 4)
            self.assertEqual(reopened_source.snapshot().series,
                             (('alpha', 3), ('api', 5),
                              ('beta', 4), ('zulu', 7)))


class HandoffAccountingTests(unittest.TestCase):
    """Acceptance 2: merge accounting, frames, scrape-pending gate, replay."""

    def test_merge_accounting_open_frame_and_scrape_pending_gate(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            source_path = tmpdir / 'source.db'
            target_path = tmpdir / 'target.db'
            build_source(source_path)
            target = build_target(target_path)

            # A source with unfinished scrape work is refused but stays usable.
            pending = Counter(source_path, 4)
            frame_id, _ = pending.begin_scrape()
            with self.assertRaises(HandoffError) as caught:
                pending.handoff_to(Counter(target_path, 3))
            self.assertEqual(caught.exception.reason, 'source_scrape_pending')
            pending.read_scrape(frame_id)
            self.assertTrue(pending.ack_scrape(frame_id))

            # Unreleased retired detail is likewise scrape-pending.  Build a
            # full-quota library, rotate, then leave the retired row unacked.
            pend_path = tmpdir / 'pending.db'
            pend = Counter(pend_path, 1)
            pend.observe('a', 1)
            pend.rotate('a', 'b')
            with self.assertRaises(HandoffError) as caught:
                pend.handoff_to(Counter(target_path, 3))
            self.assertEqual(caught.exception.reason, 'source_scrape_pending')
            f, _ = pend.begin_scrape()
            pend.read_scrape(f)
            pend.ack_scrape(f)

            # Open a target frame BEFORE the merge; it must keep serving the
            # pre-merge contents even after the merge commits.
            old_frame, old_overflow = target.begin_scrape()
            self.assertEqual(old_overflow, 0)

            # Independent target observation lands before the merge, as in
            # acceptance scenario 1: api 13 -> 17.
            self.assertEqual(target.observe('api', 4), 'api')

            source = Counter(source_path, 4)
            total_before = target.snapshot().total
            self.assertTrue(source.handoff_to(target))
            merged = target.snapshot()
            self.assertEqual(merged.total - total_before,
                             source.snapshot().total)

            self.assertEqual(merged.series,
                             (('alpha', 3), ('api', 22), ('front', 2)))
            self.assertEqual(merged.overflow, 22)
            self.assertEqual(merged.retired, MAX_COUNT + 9)
            self.assertEqual(merged.total, MAX_COUNT + 58)

            # api kept its original target generation; only alpha is new.
            with sqlite3.connect(target_path) as db:
                gens = dict(db.execute(
                    'SELECT label, generation FROM counters').fetchall())
                api_gens = [row[0] for row in db.execute(
                    'SELECT DISTINCT generation FROM counters WHERE label=?',
                    ('api',))]
            self.assertEqual(len(api_gens), 1)
            self.assertGreater(gens['alpha'], gens['api'])

            # The already-open frame still shows the old, pre-merge view.
            old_rows = target.read_scrape(old_frame)[0]
            self.assertEqual(
                sorted((label, count) for _, label, count, state in old_rows),
                [('api', 13), ('front', 2)])
            self.assertTrue(target.ack_scrape(old_frame))

            # A new frame shows merged active values and overflow, and carries
            # no retired detail originating from the source.
            new_frame, new_overflow = target.begin_scrape()
            self.assertEqual(new_overflow, 22)
            rows = target.read_scrape(new_frame)[0]
            self.assertEqual(
                sorted((label, count, state)
                       for _, label, count, state in rows),
                [('alpha', 3, 'active'),
                 ('api', 22, 'active'),
                 ('front', 2, 'active')])
            with sqlite3.connect(target_path) as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM retired').fetchone()[0], 0)
            target.ack_scrape(new_frame)

            # Source stays archived and read-only after success.
            source_after = Counter(source_path, 4)
            self.assertEqual(source_after.snapshot().overflow, 11)
            with self.assertRaises(HandoffError) as caught:
                source_after.observe('api', 1)
            self.assertEqual(caught.exception.reason, 'source_closed')
            with self.assertRaises(HandoffError) as caught:
                source_after.begin_scrape()
            self.assertEqual(caught.exception.reason, 'source_closed')

            # Replaying toward a different target is a conflict.
            fresh_target = build_target(tmpdir / 'fresh.db')
            with self.assertRaises(HandoffError) as caught:
                source_after.handoff_to(fresh_target)
            self.assertEqual(caught.exception.reason, 'target_conflict')


class HandoffCeilingRecoveryTests(unittest.TestCase):
    """Acceptance 3: ceiling rejection, recovery, no partial apply."""

    def test_target_count_overflow_unfreezes_source_and_consumes_nothing(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            source_path = tmpdir / 'source.db'
            target_path = tmpdir / 'target.db'

            source = Counter(source_path, 2)
            source.observe('a-new', 2)
            source.observe('api', 1)

            target = Counter(target_path, 2)
            target.observe('api', MAX_COUNT - 1)
            target_limit_before = target.snapshot()
            frame_id, _ = target.begin_scrape()  # open frame before the merge

            release = mp.get_context('fork').Event()

            def before_apply():
                # Another process pushes api to the ceiling while the source is
                # frozen and this call is parked before applying.
                writer = Counter(target_path, 2)
                writer.observe('api', 1)
                release.set()

            with self.assertRaises(HandoffError) as caught:
                source.handoff_to(target, before_apply=before_apply)
            self.assertEqual(caught.exception.reason, 'target_count_overflow')
            self.assertTrue(release.wait(5))

            # Target: no new label, no new generation, open frame unchanged.
            target_after = Counter(target_path, 2)
            self.assertEqual(target_after.snapshot().series,
                             (('api', MAX_COUNT),))
            with sqlite3.connect(target_path) as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM counters').fetchone()[0], 1)
                self.assertEqual(
                    db.execute("SELECT value FROM meta WHERE key='gen_seq'")
                    .fetchone()[0], 1)
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM handoff_inflows')
                    .fetchone()[0], 0)
            self.assertEqual(
                target_after.read_scrape(frame_id)[0],
                ((1, 'api', MAX_COUNT - 1, 'active'),))
            target_after.ack_scrape(frame_id)
            self.assertEqual(target_limit_before.series,
                             (('api', MAX_COUNT - 1),))

            # Source is writable again with its exact prior snapshot, and can
            # collect and scrape normally.
            source_back = Counter(source_path, 2)
            self.assertEqual(source_back.snapshot(),
                             Snapshot((('a-new', 2), ('api', 1)), 0))
            self.assertEqual(source_back.observe('api', 3), 'api')
            f, _ = source_back.begin_scrape()
            self.assertEqual(
                source_back.read_scrape(f)[0],
                ((1, 'a-new', 2, 'active'), (2, 'api', 4, 'active')))
            source_back.ack_scrape(f)
            print('\n[上限拒绝后恢复] 来源快照=%s，已可继续写入与采集'
              % (source_back.snapshot(),))

            # A roomier target accepts the handoff, including the new count.
            good_path = tmpdir / 'good-target.db'
            good = Counter(good_path, 3)
            good.observe('keep', 8)
            self.assertTrue(source_back.handoff_to(good))
            good_snap = good.snapshot()
            self.assertEqual(dict(good_snap.series),
                             {'keep': 8, 'a-new': 2, 'api': 4})
            self.assertEqual(good_snap.total, 8 + 2 + 4)

    def test_shared_overflow_ceiling_rejection_leaves_both_libraries_intact(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            source_path = tmpdir / 'source.db'
            target_path = tmpdir / 'target.db'

            # Zero source slots: every observation lands in source overflow.
            source = Counter(source_path, 0)
            source.observe('s1', 5)

            # Target overflow is already at the ceiling.
            target = Counter(target_path, 0)
            target.observe('t1', MAX_COUNT)
            target_before = target.snapshot()

            with self.assertRaises(HandoffError) as caught:
                source.handoff_to(target)
            self.assertEqual(caught.exception.reason, 'target_count_overflow')

            # No partial apply on either side.
            self.assertEqual(Counter(target_path, 0).snapshot(), target_before)
            source_back = Counter(source_path, 0)
            self.assertEqual(source_back.snapshot(), Snapshot((), 5))
            # Source recovered and can keep collecting.
            self.assertIsNone(source_back.observe('s2', 2))
            self.assertEqual(source_back.snapshot().overflow, 7)
            print('[共享 overflow 越界] 两库均无部分入账，来源恢复后 overflow=%d'
                  % source_back.snapshot().overflow)


class HandoffRuleUnitTests(unittest.TestCase):
    """Fast in-process coverage of validation and lifecycle rules."""

    def test_value_errors_for_self_target_and_unsupported_quotas(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            store = Counter(tmpdir / 'a.db', 2)
            with self.assertRaises(ValueError):
                store.handoff_to(store)
            with self.assertRaises(ValueError):
                store.handoff_to('not-a-counter')
            big_source = Counter(tmpdir / 'big-s.db', 20000)
            normal = Counter(tmpdir / 't.db', 2)
            with self.assertRaises(ValueError):
                big_source.handoff_to(normal)
            big_target = Counter(tmpdir / 'big-t.db', 20000)
            with self.assertRaises(ValueError):
                store.handoff_to(big_target)
            with self.assertRaises(ValueError):
                store.handoff_to(normal, before_apply=1)
            with self.assertRaises(ValueError):
                store.handoff_to(normal, after_apply='x')

    def test_frozen_then_conflict_and_retry_same_target_in_process(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            source = Counter(tmpdir / 's.db', 2)
            source.observe('a', 1)
            target = Counter(tmpdir / 't.db', 2)
            other = Counter(tmpdir / 'o.db', 2)

            attempts = {'before': 0}

            def before_apply():
                attempts['before'] += 1
                # While frozen, a different target is a conflict.
                with self.assertRaises(HandoffError) as caught:
                    source.handoff_to(other)
                self.assertEqual(caught.exception.reason, 'target_conflict')

            self.assertTrue(source.handoff_to(target,
                                               before_apply=before_apply))
            # Retrying the same target is a no-op replay, before_apply not rerun.
            self.assertFalse(source.handoff_to(target))
            self.assertEqual(attempts['before'], 1)
            # Closed source also refuses other targets and remains readable.
            with self.assertRaises(HandoffError) as caught:
                source.handoff_to(other)
            self.assertEqual(caught.exception.reason, 'target_conflict')
            self.assertEqual(source.snapshot().series, (('a', 1),))

    def test_zero_count_newcomer_occupies_a_slot_under_new_generation(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            source = Counter(tmpdir / 's.db', 1)
            # Admit a label, rotate it out so an active zero-count label
            # exists; release the retired detail through a confirmed frame so
            # the source has no pending scrape work at handoff time.
            source.observe('z', 2)
            source.rotate('z', 'new')   # 'new' is active at count 0
            f, _ = source.begin_scrape()
            source.read_scrape(f)
            source.ack_scrape(f)
            target = Counter(tmpdir / 't.db', 2)
            target.observe('keep', 1)
            self.assertTrue(source.handoff_to(target))
            snap = target.snapshot()
            self.assertEqual(dict(snap.series), {'keep': 1, 'new': 0})
            with sqlite3.connect(tmpdir / 't.db') as db:
                gens = dict(db.execute(
                    'SELECT label, generation FROM counters').fetchall())
            self.assertEqual(gens['keep'], 1)
            self.assertEqual(gens['new'], 2)

    def test_utf8_byte_order_governs_slot_competition(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            source = Counter(tmpdir / 's.db', 3)
            # Labels chosen so byte order differs from naive code-point-only
            # assumptions: ASCII 'A' (0x41) sorts before multibyte labels.
            for label in ('中', 'A', 'z'):
                source.observe(label, 1)
            target = Counter(tmpdir / 't.db', 2)  # only one free slot
            target.observe('occupied', 1)
            self.assertTrue(source.handoff_to(target))
            labels = {label for label, _ in target.snapshot().series}
            # Byte order: 'A' (0x41) < 'z' (0x7a) < '中' (0xe4...); only the
            # first newcomer fits, the rest flow to overflow.
            self.assertEqual(labels, {'occupied', 'A'})
            self.assertEqual(target.snapshot().overflow, 2)

    def test_target_inflow_cap_is_enforced_and_source_recovers(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            target = Counter(tmpdir / 't.db', 2)
            for i in range(TARGET_INFLOW_LIMIT):
                src = Counter(tmpdir / ('src-%d.db' % i), 1)
                src.observe('label', 1)
                self.assertTrue(src.handoff_to(target))
            overflow_one = target.snapshot()
            extra = Counter(tmpdir / 'src-extra.db', 1)
            extra.observe('label', 1)
            with self.assertRaises(HandoffError) as caught:
                extra.handoff_to(target)
            self.assertEqual(caught.exception.reason, 'target_inflow_full')
            # The rejected source is unfrozen and fully usable again.
            self.assertEqual(extra.observe('label', 2), 'label')
            self.assertEqual(target.snapshot(), overflow_one)

    def test_replay_after_before_apply_exception_continues_same_handoff(self):
        with TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            source = Counter(tmpdir / 's.db', 1)
            source.observe('a', 1)
            target = Counter(tmpdir / 't.db', 1)
            calls = {'n': 0}

            def flaky():
                calls['n'] += 1
                raise RuntimeError('callback boom')

            with self.assertRaises(RuntimeError):
                source.handoff_to(target, before_apply=flaky)
            # The freeze persisted; the callback must not run again on retry.
            self.assertTrue(source.handoff_to(target))
            self.assertEqual(calls['n'], 1)
            self.assertEqual(dict(target.snapshot().series), {'a': 1})


if __name__ == '__main__':
    unittest.main(verbosity=2)
