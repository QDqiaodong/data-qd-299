# Cardinality-limited metrics counter with online rotation and resumable scrapes.
#
# The public surface from the first version is preserved:
#   Counter(path, limit), Counter.observe(label, increment), Counter.snapshot()
#   Snapshot(series, overflow)
# New in this version:
#   Counter.rotate(outgoing, incoming) -> generation
#   Counter.begin_scrape(*, after_cut=None) -> (frame_id, overflow)
#   Counter.read_scrape(frame_id, after=None, limit=64) -> (rows, next_after)
#   Counter.ack_scrape(frame_id) -> bool
#   Snapshot.retired / Snapshot.total (retired included)
#   ScrapeError with a .reason attribute.
# New in this version:
#   Counter.handoff_to(target, *, before_apply=None, after_apply=None)
#   HandoffError with a .reason attribute.
#
# All state lives in one local SQLite database; only the Python standard library
# is used.  Every write entry point takes a short BEGIN IMMEDIATE transaction;
# sequence numbers (generations and frame ids) are allocated inside that
# transaction, so a failed call never consumes an id or mutates counts.
#
# Handoff state is fully persisted.  A sealed ('frozen') source keeps every
# previously committed count and rejects writes; once the target commits the
# single merge the source becomes permanently 'closed' but stays readable.
# Retrying the same (source, target) pair after any process exit converges to
# the same business result and applies the target merge at most once.

import os
import sqlite3
import uuid
from contextlib import closing, contextmanager
from dataclasses import dataclass


MAX_COUNT = 2**63 - 1          # signed 64-bit per-count / overflow ceiling
MAX_GENERATION = MAX_COUNT     # generations and frame ids are positive int64
RETIREMENT_BACKLOG_LIMIT = 64  # unreleased retired generations kept per library
MAX_PAGE_SIZE = 64
MAX_LABEL_BYTES = 128
# Handoff support is only part of the API for the documented quota band.
# Larger legacy limits keep the pre-handoff API behavior.
HANDOFF_LIMIT_MAX = 16384
# At most this many distinct source databases may merge into one target.
TARGET_INFLOW_LIMIT = 64


class ScrapeError(Exception):
    """A scrape protocol violation.

    ``reason`` is one of:
      'unread_cursor'          - resume cursor was never handed out by a read
      'incomplete_frame'       - the final page has not been delivered
      'unknown_frame'          - frame id is not the current/open or last acked
      'retirement_backlog_full'- 64 unreleased retired generations already kept
    """

    def __init__(self, reason, message=None):
        self.reason = reason
        super().__init__(message or reason)


class HandoffError(Exception):
    """A handoff protocol violation.

    ``reason`` is one of:
      'source_scrape_pending'  - the source has an unconfirmed frame or
                                 retired detail that no frame has confirmed yet
      'source_frozen'          - the source is sealed for an in-progress
                                 handoff; observe/rotate/begin_scrape are refused
      'source_closed'          - the source handoff completed; every write
                                 entry is permanently refused
      'target_conflict'        - a frozen/closed source may only talk to the
                                 same persisted target identity
      'target_count_overflow'  - a target count or its shared overflow would
                                 exceed the signed 64-bit ceiling; nothing was
                                 applied and the source is writable again
      'target_inflow_full'     - the target already merged 64 distinct sources
    """

    def __init__(self, reason, message=None):
        self.reason = reason
        super().__init__(message or reason)


@dataclass(frozen=True)
class Snapshot:
    series: tuple
    overflow: int
    # Sum of the ending counts of every generation that has ever been retired.
    # This aggregate is arbitrary Python precision and is never clamped to the
    # per-series signed 64-bit limit.  Default 0 keeps Snapshot(series,
    # overflow) construction and equality from the original API working.
    retired: int = 0

    @property
    def total(self):
        return (self.overflow
                + sum(count for _, count in self.series)
                + self.retired)


def _check_label(label):
    if not isinstance(label, str) or not label or len(label.encode('utf-8')) > MAX_LABEL_BYTES:
        raise ValueError('expected a nonempty label of at most 128 UTF-8 bytes')


def _check_positive_int64(value, name):
    # bool is a subclass of int but is explicitly rejected.
    if type(value) is not int or isinstance(value, bool) or value <= 0 or value > MAX_COUNT:
        raise ValueError('%s must be a positive signed 64-bit integer' % name)


class Counter:
    def __init__(self, path, limit):
        if type(limit) is not int or isinstance(limit, bool) or not 0 <= limit <= MAX_COUNT:
            raise ValueError('limit must be a nonnegative integer')
        self.path, self.limit = path, limit
        self._identity = None
        with self._db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS policy (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'series_limit INTEGER NOT NULL, overflow INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO policy VALUES (1,?,0)', (limit,))
            if db.execute('SELECT series_limit FROM policy').fetchone()[0] != limit:
                raise ValueError('series limit differs from persisted policy')

            # Active (currently admitted) series.  The original table shape was
            # (label TEXT PRIMARY KEY, count INTEGER NOT NULL); the generation
            # column is added in place and back-filled once, sorted by label.
            db.execute('CREATE TABLE IF NOT EXISTS counters (label TEXT PRIMARY KEY, count INTEGER NOT NULL)')
            columns = [row[1] for row in db.execute('PRAGMA table_info(counters)')]
            if 'generation' not in columns:
                db.execute('ALTER TABLE counters ADD COLUMN generation INTEGER')
                old_labels = [row[0] for row in db.execute('SELECT label FROM counters ORDER BY label')]
                for index, label in enumerate(old_labels, start=1):
                    db.execute('UPDATE counters SET generation=? WHERE label=?', (index, label))
                migrated_generation_count = len(old_labels)
            else:
                migrated_generation_count = None

            # Monotonic library-wide sequences.  gen_seq is the largest
            # generation ever allocated; frame_seq the largest frame id.
            db.execute('CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)')
            db.execute("INSERT OR IGNORE INTO meta(key, value) VALUES ('gen_seq', 0)")
            db.execute("INSERT OR IGNORE INTO meta(key, value) VALUES ('frame_seq', 0)")
            db.execute("INSERT OR IGNORE INTO meta(key, value) VALUES ('last_acked_frame', 0)")
            if migrated_generation_count is not None:
                # Fresh meta row just inserted with 0; the back-fill above
                # assigned exactly 1..N in label order.
                db.execute("UPDATE meta SET value=? WHERE key='gen_seq' AND value=0",
                           (migrated_generation_count,))

            # Retired generations.  Rows are retained after acknowledgement so
            # snapshot().retired stays cumulative; ``released`` marks the
            # generations already delivered inside an acknowledged frame and
            # therefore frees backlog slots.
            db.execute('CREATE TABLE IF NOT EXISTS retired ('
                       'generation INTEGER PRIMARY KEY, '
                       'label TEXT NOT NULL, '
                       'end_count INTEGER NOT NULL, '
                       'released INTEGER NOT NULL DEFAULT 0)')

            # One row per scrape frame.  A frame is 'open' until its complete
            # final page has been read and ack_scrape succeeds; at most one
            # open frame exists per library.
            db.execute('CREATE TABLE IF NOT EXISTS scrape_frames ('
                       'frame_id INTEGER PRIMARY KEY, '
                       'overflow INTEGER NOT NULL, '
                       "status TEXT NOT NULL CHECK(status IN ('open','acked')), "
                       'end_delivered INTEGER NOT NULL DEFAULT 0)')

            # Frozen frame contents: a point-in-time copy of active
            # generations (state='active') and all then-unreleased retired
            # generations (state='retired').  This is what page reads serve,
            # so later writes and rotations never change a delivered frame.
            db.execute('CREATE TABLE IF NOT EXISTS frame_rows ('
                       'frame_id INTEGER NOT NULL, '
                       'generation INTEGER NOT NULL, '
                       'label TEXT NOT NULL, '
                       'count INTEGER NOT NULL, '
                       "state TEXT NOT NULL CHECK(state IN ('active','retired')), "
                       'PRIMARY KEY (frame_id, generation))')

            # Resume cursors that were actually handed to a reader as
            # next_after values by a successful page read.  Persisted so a
            # collector process can die and resume with its saved cursor.
            db.execute('CREATE TABLE IF NOT EXISTS frame_cursors ('
                       'frame_id INTEGER NOT NULL, '
                       'cursor INTEGER NOT NULL, '
                       'PRIMARY KEY (frame_id, cursor))')

            # Persistent handoff identity of *this* database.  Generated once
            # and never reused by another file, so a target can tell distinct
            # sources apart even if they are opened under different paths.
            db.execute('CREATE TABLE IF NOT EXISTS db_identity ('
                       'id INTEGER PRIMARY KEY CHECK(id=1), '
                       'identity TEXT NOT NULL)')
            if db.execute('SELECT identity FROM db_identity').fetchone() is None:
                db.execute('INSERT INTO db_identity (id, identity) VALUES (1, ?)',
                           (uuid.uuid4().hex,))

            # The single handoff lifecycle row of a source database:
            #   active - normal collection, writes allowed
            #   frozen - sealed for an in-progress handoff, writes refused,
            #            all committed counts are part of the handoff
            #   closed - target merge confirmed; writes permanently refused,
            #            snapshots remain available as the decommissioned ledger
            # target_identity/target_path pin the only target this handoff may
            # touch; pre_apply_done means before_apply has already run (or was
            # scheduled in the freeze commit) and must never run again.
            db.execute('CREATE TABLE IF NOT EXISTS handoff_state ('
                       'id INTEGER PRIMARY KEY CHECK(id=1), '
                       "state TEXT NOT NULL CHECK(state IN ('active','frozen','closed')), "
                       'target_identity TEXT, '
                       'target_path TEXT, '
                       'pre_apply_done INTEGER NOT NULL DEFAULT 0)')
            db.execute('INSERT OR IGNORE INTO handoff_state '
                       "(id, state, target_identity, target_path, pre_apply_done) "
                       "VALUES (1, 'active', NULL, NULL, 0)")

            # Target side: one row per distinct source that has merged in.
            # Its presence is the durable exactly-once marker, so concurrent or
            # post-restart retries of the same source never apply twice.
            db.execute('CREATE TABLE IF NOT EXISTS handoff_inflows ('
                       'source_identity TEXT PRIMARY KEY, '
                       'source_path TEXT NOT NULL)')

            # Cumulative retired totals absorbed from sources.  Stored as a
            # decimal text value so the arbitrary-precision aggregate is not
            # clamped to a 64-bit integer; one scalar row is sufficient.
            db.execute('CREATE TABLE IF NOT EXISTS handoff_retired ('
                       'id INTEGER PRIMARY KEY CHECK(id=1), '
                       'value TEXT NOT NULL)')
            db.execute('INSERT OR IGNORE INTO handoff_retired (id, value) '
                       "VALUES (1, '0')")

    @contextmanager
    def _db(self, *, write=False):
        # timeout gives concurrent processes a short busy-retry window; every
        # transaction here is short and no callback runs inside one.
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def _add(current, increment):
        total = current + increment
        if total > MAX_COUNT:
            raise OverflowError('metric count exceeds SQLite integer range')
        return total

    @staticmethod
    def _next_sequence(db, key):
        current = db.execute('SELECT value FROM meta WHERE key=?', (key,)).fetchone()[0]
        nxt = current + 1
        if nxt > MAX_GENERATION:
            raise OverflowError('sequence %s exhausted' % key)
        db.execute('UPDATE meta SET value=? WHERE key=?', (nxt, key))
        return nxt

    def _identity_value(self, db):
        # Cached per process; the value itself never changes on disk.
        if self._identity is None:
            self._identity = db.execute(
                'SELECT identity FROM db_identity WHERE id=1').fetchone()[0]
        return self._identity

    def _require_writable(self, db):
        """Guard for source-side write entries while a handoff is in flight."""
        state = db.execute(
            'SELECT state FROM handoff_state WHERE id=1').fetchone()[0]
        if state == 'frozen':
            raise HandoffError('source_frozen')
        if state == 'closed':
            raise HandoffError('source_closed')
        return state

    def observe(self, label, increment=1):
        """Attribute an increment to an active series, else to shared overflow.

        Returns the admitted label when the observation hit an explicit
        series, or None when it went to overflow.  A label admitted for the
        first time (including after a rotation) receives a fresh generation.
        """
        _check_label(label)
        if type(increment) is not int or isinstance(increment, bool) or not 1 <= increment <= MAX_COUNT:
            raise ValueError('invalid increment')
        with self._db(write=True) as db:
            self._require_writable(db)
            row = db.execute('SELECT count FROM counters WHERE label=?', (label,)).fetchone()
            if row is not None:
                db.execute('UPDATE counters SET count=? WHERE label=?',
                           (self._add(row[0], increment), label))
                return label
            if db.execute('SELECT COUNT(*) FROM counters').fetchone()[0] < self.limit:
                generation = self._next_sequence(db, 'gen_seq')
                db.execute('INSERT INTO counters (label, count, generation) VALUES (?, ?, ?)',
                           (label, increment, generation))
                return label
            overflow = db.execute('SELECT overflow FROM policy').fetchone()[0]
            db.execute('UPDATE policy SET overflow=? WHERE id=1',
                       (self._add(overflow, increment),))
            return None

    def rotate(self, outgoing, incoming):
        """Replace active ``outgoing`` with unadmitted ``incoming`` atomically.

        The outgoing generation retires at its current ending count and the
        incoming label starts at zero under a brand-new generation.  Returns
        the incoming generation.  All validation and the backlog check happen
        in one write transaction; any failure rolls back without consuming a
        generation.
        """
        _check_label(outgoing)
        _check_label(incoming)
        if outgoing == incoming:
            raise ValueError('outgoing and incoming must be distinct labels')
        with self._db(write=True) as db:
            self._require_writable(db)
            limit = db.execute('SELECT series_limit FROM policy').fetchone()[0]

            out_row = db.execute('SELECT generation, count FROM counters WHERE label=?',
                                 (outgoing,)).fetchone()
            if out_row is None:
                raise ValueError('outgoing label is not currently admitted')

            active_count = db.execute('SELECT COUNT(*) FROM counters').fetchone()[0]
            if active_count != limit:
                raise ValueError('rotation requires a full slot quota')

            if db.execute('SELECT 1 FROM counters WHERE label=?', (incoming,)).fetchone() is not None:
                raise ValueError('incoming label is already admitted')

            backlog = db.execute('SELECT COUNT(*) FROM retired WHERE released=0').fetchone()[0]
            if backlog >= RETIREMENT_BACKLOG_LIMIT:
                raise ScrapeError('retirement_backlog_full',
                                  'up to %d unreleased retired generations are retained'
                                  % RETIREMENT_BACKLOG_LIMIT)

            outgoing_generation, outgoing_count = out_row
            new_generation = self._next_sequence(db, 'gen_seq')

            # One commit covers retirement, slot hand-over and generation
            # allocation.  The retired ending count is the count as of this
            # commit; later observations of the old name go to overflow until
            # that name is admitted again under a new generation.
            db.execute('INSERT INTO retired (generation, label, end_count, released) '
                       'VALUES (?, ?, ?, 0)',
                       (outgoing_generation, outgoing, outgoing_count))
            db.execute('DELETE FROM counters WHERE label=?', (outgoing,))
            db.execute('INSERT INTO counters (label, count, generation) VALUES (?, 0, ?)',
                       (incoming, new_generation))
            return new_generation

    def snapshot(self):
        with self._db() as db:
            series = tuple(db.execute(
                'SELECT label, count FROM counters ORDER BY label').fetchall())
            overflow = db.execute('SELECT overflow FROM policy').fetchone()[0]
            # Sum in Python so the aggregate is exact and unbounded by the
            # per-count 64-bit ceiling (SQLite SUM could promote to float).
            # Locally retired generations plus the arbitrary-precision retired
            # totals handed in from other sources are both part of the
            # cumulative ledger.
            retired = sum(row[0] for row in db.execute(
                'SELECT end_count FROM retired').fetchall())
            retired += int(db.execute(
                'SELECT value FROM handoff_retired WHERE id=1').fetchone()[0])
            return Snapshot(series, overflow, retired)

    # ------------------------------------------------------------------ scrape

    def begin_scrape(self, *, after_cut=None):
        """Return ``(frame_id, overflow)`` for the current scrape frame.

        With no unconfirmed frame this freezes one committed point in time:
        every active generation at that point, every then-unreleased retired
        generation, and the shared overflow.  The frame is fully materialized
        and committed before ``after_cut`` runs, so the callback never holds a
        database lock and independent processes may commit concurrently.

        If an open/unconfirmed frame already exists its identity and frozen
        overflow are returned unchanged (and ``after_cut`` is not invoked).
        """
        with self._db(write=True) as db:
            self._require_writable(db)
            existing = db.execute(
                "SELECT frame_id, overflow FROM scrape_frames WHERE status='open' "
                'ORDER BY frame_id LIMIT 1').fetchone()
            if existing is not None:
                return existing[0], existing[1]

            frame_id = self._next_sequence(db, 'frame_seq')
            overflow = db.execute('SELECT overflow FROM policy WHERE id=1').fetchone()[0]
            db.execute('INSERT INTO scrape_frames (frame_id, overflow, status, end_delivered) '
                       "VALUES (?, ?, 'open', 0)", (frame_id, overflow))
            # Set-based materialization keeps the Python heap flat even for
            # tens of thousands of rows: no row is fetched into Python here.
            db.execute(
                'INSERT INTO frame_rows (frame_id, generation, label, count, state) '
                'SELECT ?, generation, label, count, ? FROM counters '
                'UNION ALL '
                'SELECT ?, generation, label, end_count, ? FROM retired WHERE released=0',
                (frame_id, 'active', frame_id, 'retired'))
        # The cut is fixed and the frame is complete and recoverable.  Run the
        # optional callback outside any transaction; exceptions propagate as
        # the original exception and the committed frame stays recoverable.
        if after_cut is not None:
            after_cut()
        return frame_id, overflow

    def read_scrape(self, frame_id, after=None, limit=64):
        """Read one ordered page of a frame as ``(rows, next_after)``.

        ``rows`` is a tuple of ``(generation, label, count, state)`` ordered by
        generation ascending.  ``after`` is a previously returned
        ``next_after`` (or None for the first page).  Progress is persisted,
        so pages are stable across re-reads, process exits and restarts.
        """
        _check_positive_int64(frame_id, 'frame_id')
        if after is not None:
            _check_positive_int64(after, 'after')
        if type(limit) is not int or isinstance(limit, bool) or not 1 <= limit <= MAX_PAGE_SIZE:
            raise ValueError('limit must be an integer in 1..%d' % MAX_PAGE_SIZE)

        cursor = after if after is not None else 0
        with self._db(write=True) as db:
            frame = db.execute(
                'SELECT status, end_delivered FROM scrape_frames WHERE frame_id=?',
                (frame_id,)).fetchone()
            if frame is None or frame[0] != 'open':
                raise ScrapeError('unknown_frame')

            if after is not None:
                belongs = db.execute(
                    'SELECT 1 FROM frame_rows WHERE frame_id=? AND generation=?',
                    (frame_id, after)).fetchone()
                if belongs is None:
                    raise ValueError('after must be a generation contained in this frame')
                covered = db.execute(
                    'SELECT 1 FROM frame_cursors WHERE frame_id=? AND cursor=?',
                    (frame_id, after)).fetchone()
                if covered is None:
                    raise ScrapeError('unread_cursor',
                                       'cursor %s was not produced by a prior successful read' % after)

            # Fetch one extra row to distinguish a full page from the final
            # page without relying on a second query.
            fetched = db.execute(
                'SELECT generation, label, count, state FROM frame_rows '
                'WHERE frame_id=? AND generation > ? ORDER BY generation LIMIT ?',
                (frame_id, cursor, limit + 1)).fetchall()

            if len(fetched) > limit:
                page = fetched[:limit]
                next_after = page[-1][0]
                db.execute('INSERT OR IGNORE INTO frame_cursors (frame_id, cursor) VALUES (?, ?)',
                           (frame_id, next_after))
            else:
                page = fetched
                next_after = None
                db.execute('UPDATE scrape_frames SET end_delivered=1 WHERE frame_id=?',
                           (frame_id,))

            rows = tuple((generation, label, count, state)
                         for generation, label, count, state in page)
            return rows, next_after

    def ack_scrape(self, frame_id):
        """Confirm that every page of ``frame_id`` is safely stored locally.

        Returns True for the first successful acknowledgement of the current
        complete frame, False when replaying the most recently acked id.
        Raises ScrapeError('incomplete_frame') if the final page was never
        delivered and ScrapeError('unknown_frame') for any other id.
        """
        _check_positive_int64(frame_id, 'frame_id')
        with self._db(write=True) as db:
            last_acked = db.execute(
                "SELECT value FROM meta WHERE key='last_acked_frame'").fetchone()[0]
            if frame_id == last_acked:
                # Replay of the latest successful confirmation is idempotent
                # and must not touch the current frame or release anything.
                return False

            frame = db.execute(
                'SELECT status, end_delivered FROM scrape_frames WHERE frame_id=?',
                (frame_id,)).fetchone()
            if frame is None or frame[0] != 'open':
                raise ScrapeError('unknown_frame')
            if not frame[1]:
                raise ScrapeError('incomplete_frame')

            # Release exactly the retired generations delivered as retired
            # rows in THIS frame.  An earlier frame that reported a generation
            # as still active can never release its retirement here.
            db.execute(
                'UPDATE retired SET released=1 WHERE generation IN ('
                'SELECT generation FROM frame_rows '
                'WHERE frame_id=? AND state=?)',
                (frame_id, 'retired'))
            db.execute("UPDATE scrape_frames SET status='acked' WHERE frame_id=?",
                       (frame_id,))
            db.execute("UPDATE meta SET value=? WHERE key='last_acked_frame'",
                       (frame_id,))
            # Delivered frame detail may be discarded; the cumulative
            # snapshot().retired comes from the retained retired history.
            db.execute('DELETE FROM frame_rows WHERE frame_id=?', (frame_id,))
            db.execute('DELETE FROM frame_cursors WHERE frame_id=?', (frame_id,))
            return True

    # ---------------------------------------------------------------- handoff

    def handoff_to(self, target, *, before_apply=None, after_apply=None):
        """Hand this source's final cumulative values over to ``target``.

        The lifecycle is crash-safe and replay-safe.  The source is first
        sealed ('frozen') in its own committed transaction, which both
        publishes the freeze and records the only target identity this handoff
        may ever touch.  The target merge is one target-side transaction that
        is idempotent on the persisted source identity, so concurrent calls
        and retries after any process exit apply it at most once.  The source
        is then marked permanently 'closed'.

        Returns True when this call performed the target merge, False when the
        merge was already present (this call only observed the result or
        finished the source close-out).
        """
        if not isinstance(target, Counter):
            raise ValueError('target must be an open Counter')
        if before_apply is not None and not callable(before_apply):
            raise ValueError('before_apply must be callable')
        if after_apply is not None and not callable(after_apply):
            raise ValueError('after_apply must be callable')
        # Handoff is only part of the API for the documented quota band;
        # larger legacy quotas keep the pre-handoff API.
        if not 0 <= self.limit <= HANDOFF_LIMIT_MAX or \
                not 0 <= target.limit <= HANDOFF_LIMIT_MAX:
            raise ValueError('handoff supports limits in 0..%d' % HANDOFF_LIMIT_MAX)

        # Same file means same database identity; pinning by resolved path is
        # enough here and never aliases a different file.
        if os.path.realpath(self.path) == os.path.realpath(target.path):
            raise ValueError('a Counter cannot hand off to itself')

        # The target identity is immutable and lives in the target file; read
        # it on the target's own short connection before any source transaction
        # so no cross-database query ever runs inside a held lock.
        with closing(sqlite3.connect(target.path, timeout=2)) as tdb0:
            target_identity = tdb0.execute(
                'SELECT identity FROM db_identity WHERE id=1').fetchone()[0]
        target._identity = target_identity
        target_path = os.path.realpath(target.path)

        # ----- phase 1: source gate and freeze (one source write transaction)
        with self._db(write=True) as sdb:
            source_identity = self._identity_value(sdb)

            row = sdb.execute(
                'SELECT state, target_identity FROM handoff_state WHERE id=1'
            ).fetchone()
            state, bound_identity = row

            if state == 'closed':
                # A completed handoff only accepts replays toward the same
                # persisted target; nothing is changed in any database.
                if bound_identity != target_identity:
                    raise HandoffError('target_conflict')
                return False

            if state == 'frozen':
                if bound_identity != target_identity:
                    raise HandoffError('target_conflict')
                freshly_frozen = False
            else:  # 'active': every scrape must be fully settled first
                open_frame = sdb.execute(
                    "SELECT 1 FROM scrape_frames WHERE status='open' LIMIT 1"
                ).fetchone()
                pending_retired = sdb.execute(
                    'SELECT 1 FROM retired WHERE released=0 LIMIT 1').fetchone()
                if open_frame is not None or pending_retired is not None:
                    # The source stays fully writable; the collector can finish
                    # the frame and retry.
                    raise HandoffError('source_scrape_pending')
                # The freeze commit contains every count committed so far and
                # is durable before any target-side work begins.  Concurrent
                # source writers either committed before this lock (and are
                # included) or now hit the frozen guard and are refused.
                sdb.execute(
                    "UPDATE handoff_state SET state='frozen', target_identity=?, "
                    'target_path=?, pre_apply_done=1 WHERE id=1',
                    (target_identity, target_path))
                freshly_frozen = True

        # before_apply runs only for the call that performed the persistent
        # freeze, never again on a retry, and always outside any transaction so
        # it holds no database lock.  An exception propagates unchanged; the
        # freeze stays durable and a same-target retry simply continues.
        if freshly_frozen and before_apply is not None:
            before_apply()

        # ----- phase 2: the single, idempotent target merge transaction
        try:
            with target._db(write=True) as tdb:
                # Exactly-once marker: another concurrent or earlier attempt may
                # have already applied this same source.
                already = tdb.execute(
                    'SELECT 1 FROM handoff_inflows WHERE source_identity=?',
                    (source_identity,)).fetchone()
                if already is not None:
                    applied_here = False
                else:
                    inflow_count = tdb.execute(
                        'SELECT COUNT(*) FROM handoff_inflows').fetchone()[0]
                    if inflow_count >= TARGET_INFLOW_LIMIT:
                        raise HandoffError('target_inflow_full')

                    # Re-read the source state inside the target transaction
                    # (a separate short read-only connection takes no source
                    # write lock) so two retries can never disagree on whether
                    # this freeze still applies.
                    with closing(sqlite3.connect(self.path, timeout=2)) as check_db:
                        source_state = check_db.execute(
                            'SELECT state, target_identity FROM handoff_state '
                            'WHERE id=1').fetchone()
                    if source_state[0] != 'frozen' or \
                            source_state[1] != target_identity:
                        raise HandoffError('target_conflict')

                    source_snapshot = self.snapshot()
                    target_limit = tdb.execute(
                        'SELECT series_limit FROM policy').fetchone()[0]

                    target_counts = dict(
                        tdb.execute('SELECT label, count FROM counters').fetchall())
                    target_overflow = tdb.execute(
                        'SELECT overflow FROM policy WHERE id=1').fetchone()[0]

                    # 1. Same-name labels accumulate onto the existing target
                    #    generation; every ceiling is checked before any write.
                    merged_counts = dict(target_counts)
                    for label, count in source_snapshot.series:
                        if label in merged_counts:
                            new_value = merged_counts[label] + count
                            if new_value > MAX_COUNT:
                                raise HandoffError('target_count_overflow')
                            merged_counts[label] = new_value

                    # 2. Remaining source labels compete by UTF-8 byte order for
                    #    the free slots; admitted ones keep their count (zero
                    #    included) under a fresh target generation.
                    free_slots = target_limit - len(merged_counts)
                    newcomers = sorted(
                        ((label, count)
                         for label, count in source_snapshot.series
                         if label not in target_counts),
                        key=lambda item: item[0].encode('utf-8'))
                    admitted = newcomers[:max(0, free_slots)]
                    rejected = newcomers[max(0, free_slots):]

                    overflow_delta = source_snapshot.overflow + \
                        sum(count for _, count in rejected)
                    new_overflow = target_overflow + overflow_delta
                    if new_overflow > MAX_COUNT:
                        raise HandoffError('target_count_overflow')

                    # All checks passed; apply one atomic change set.
                    for label, count in source_snapshot.series:
                        if label in target_counts:
                            tdb.execute(
                                'UPDATE counters SET count=? WHERE label=?',
                                (merged_counts[label], label))
                    for label, count in admitted:
                        new_generation = target._next_sequence(tdb, 'gen_seq')
                        tdb.execute(
                            'INSERT INTO counters (label, count, generation) '
                            'VALUES (?, ?, ?)', (label, count, new_generation))
                    tdb.execute(
                        'UPDATE policy SET overflow=? WHERE id=1',
                        (new_overflow,))
                    # Retired totals are an arbitrary-precision scalar; they
                    # create no retired detail, frame rows, backlog or slots.
                    prior_retired = int(tdb.execute(
                        'SELECT value FROM handoff_retired WHERE id=1'
                    ).fetchone()[0])
                    tdb.execute(
                        'UPDATE handoff_retired SET value=? WHERE id=1',
                        (str(prior_retired + source_snapshot.retired),))
                    tdb.execute(
                        'INSERT INTO handoff_inflows '
                        '(source_identity, source_path) VALUES (?, ?)',
                        (source_identity, os.path.realpath(self.path)))
                    applied_here = True
        except HandoffError as exc:
            if exc.reason in ('target_count_overflow', 'target_inflow_full'):
                # The target transaction rolled back untouched; make the source
                # writable again so the operator can fix the target and retry.
                with self._db(write=True) as sdb:
                    sdb.execute(
                        "UPDATE handoff_state SET state='active', "
                        'target_identity=NULL, target_path=NULL, '
                        'pre_apply_done=0 WHERE id=1')
            raise

        # ----- phase 3: close-out and after_apply
        if applied_here and after_apply is not None:
            # The merge is already publicly visible; the source is still frozen
            # so it cannot be written.  The callback runs outside any lock and
            # never touches these databases.  A failure propagates and a replay
            # performs only the close-out below.
            after_apply()

        with self._db(write=True) as sdb:
            sdb.execute(
                "UPDATE handoff_state SET state='closed' WHERE id=1")

        return applied_here
