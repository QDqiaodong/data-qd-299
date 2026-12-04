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

import json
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
# Bounded overflow diagnostics: window capacities and capture budgets.
MIN_WINDOW_CAPACITY = 4
MAX_WINDOW_CAPACITY = 64
MAX_CAPTURE_LIMIT = 64
MAX_SAMPLE_BYTES = 512
MAX_MERGED_REPORTS = 8


def _strict_int(value):
    """True only for genuine ints (booleans rejected)."""
    return type(value) is int and not isinstance(value, bool)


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


class SpoolError(Exception):
    """A persistent two-ledger spool protocol violation.

    ``reason`` is one of:
      'target_conflict'    - a destination name is bound to a different
                              persistent target database identity, or a target
                              database is already served by another spool
      'packet_conflict'     - the same (producer, seq) was cached with
                              different observations
      'outside_window'      - the seq lies beyond the producer's credit window
      'pending'             - a receipt was read before both targets committed
                              the packet
      'released'            - the seq's packet and receipts were released and
                              cleaned up
      'not_delivered'       - release(through) asked for a position some
                              target has not committed yet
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

            # Short-term overflow diagnostic windows.  At most one window row
            # exists at a time: opening a new window deletes the previous
            # (closed) window and its labels, so the last closed window stays
            # re-readable until the next one opens.  Weight/error are stored as
            # TEXT so arbitrary-precision integer totals never hit the 64-bit
            # SQLite integer ceiling.  At most ``capacity`` label rows exist per
            # window (bounded Misra-Gries summary, never per-observation rows).
            db.execute('CREATE TABLE IF NOT EXISTS diag_windows ('
                       'window_id INTEGER PRIMARY KEY, '
                       "status TEXT NOT NULL CHECK(status IN ('open','closed')), "
                       'capacity INTEGER NOT NULL, '
                       'weight TEXT NOT NULL, '
                       'error TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS diag_window_labels ('
                       'window_id INTEGER NOT NULL, '
                       'label TEXT NOT NULL, '
                       'count TEXT NOT NULL, '
                       'PRIMARY KEY (window_id, label)) WITHOUT ROWID')

            # The single, most recently installed capture configuration.  A
            # new successful installation replaces this row and every sample in
            # diag_capture_samples in one transaction.
            db.execute('CREATE TABLE IF NOT EXISTS diag_capture ('
                       'id INTEGER PRIMARY KEY CHECK(id=1), '
                       'window_id INTEGER NOT NULL, '
                       'capacity INTEGER NOT NULL, '
                       'threshold TEXT NOT NULL, '
                       'total_limit INTEGER NOT NULL, '
                       'per_label_limit INTEGER NOT NULL, '
                       'used_total INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS diag_capture_bounds ('
                       'label TEXT PRIMARY KEY, '
                       'lower TEXT NOT NULL) WITHOUT ROWID')
            db.execute('CREATE TABLE IF NOT EXISTS diag_capture_used ('
                       'label TEXT PRIMARY KEY, '
                       'used INTEGER NOT NULL) WITHOUT ROWID')
            db.execute('CREATE TABLE IF NOT EXISTS diag_capture_samples ('
                       'seq INTEGER PRIMARY KEY AUTOINCREMENT, '
                       'window_id INTEGER NOT NULL, '
                       'label TEXT NOT NULL, '
                       'payload BLOB NOT NULL)')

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

    def _record_overflow_window(self, db, label, increment):
        """Fold one overflow observation into the open window's bounded summary.

        Weighted Misra-Gries with exactly ``capacity`` tracked labels.  The
        persisted error term is the total weight ever removed in compactions;
        it is also the closed-interval upper bound for every label that is not
        tracked.  Only observations that actually wrote the shared overflow
        reach this method, so handoff inflows, retirements and rejected writes
        never contribute weight.
        """
        window = db.execute(
            "SELECT window_id, capacity, weight, error FROM diag_windows "
            "WHERE status='open'").fetchone()
        if window is None:
            return
        window_id, capacity, weight_text, error_text = window
        weight = int(weight_text) + increment
        db.execute('UPDATE diag_windows SET weight=? WHERE window_id=?',
                   (str(weight), window_id))

        row = db.execute(
            'SELECT count FROM diag_window_labels WHERE window_id=? AND label=?',
            (window_id, label)).fetchone()
        if row is not None:
            db.execute(
                'UPDATE diag_window_labels SET count=? WHERE window_id=? AND label=?',
                (str(int(row[0]) + increment), window_id, label))
            return

        tracked = db.execute(
            'SELECT COUNT(*) FROM diag_window_labels WHERE window_id=?',
            (window_id,)).fetchone()[0]
        if tracked < capacity:
            db.execute(
                'INSERT INTO diag_window_labels (window_id, label, count) '
                'VALUES (?, ?, ?)', (window_id, label, str(increment)))
            return

        # Summary full.  The newcomer joins as the (capacity+1)-th participant
        # and every participant loses delta = min(smallest tracked count,
        # increment): exactly (capacity+1)*delta weight leaves the summary, so
        # the cumulative error E keeps the weighted Misra-Gries invariant
        # (capacity+1)*E <= W.  Participants at delta disappear, the rest keep
        # count-delta and the newcomer survives (at increment-delta) only when
        # it was not itself the minimum.  Row count never exceeds capacity.
        minimum = db.execute(
            'SELECT MIN(CAST(count AS INTEGER)) FROM diag_window_labels '
            'WHERE window_id=?', (window_id,)).fetchone()[0]
        delta = min(minimum, increment)
        error = int(error_text) + delta
        db.execute(
            'DELETE FROM diag_window_labels WHERE window_id=? '
            'AND CAST(count AS INTEGER) <= ?', (window_id, delta))
        db.execute(
            'UPDATE diag_window_labels SET count=CAST(count AS INTEGER) - ? '
            'WHERE window_id=?', (delta, window_id))
        if increment > delta:
            db.execute(
                'INSERT INTO diag_window_labels (window_id, label, count) '
                'VALUES (?, ?, ?)', (window_id, label, str(increment - delta)))
        db.execute('UPDATE diag_windows SET error=? WHERE window_id=?',
                   (str(error), window_id))

    def _observe_in_tx(self, db, label, increment):
        """Counting core running inside an already-open write transaction.

        Returns the admitted label on the active-series path and None when the
        observation wrote the shared overflow.  The overflow path is the only
        place that feeds an open diagnostic window.
        """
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
        self._record_overflow_window(db, label, increment)
        return None

    def observe(self, label, increment=1):
        """Attribute an increment to an active series, else to shared overflow.

        Returns the admitted label when the observation hit an explicit
        series, or None when it went to overflow.  A label admitted for the
        first time (including after a rotation) receives a fresh generation.
        """
        _check_label(label)
        if not _strict_int(increment) or not 1 <= increment <= MAX_COUNT:
            raise ValueError('invalid increment')
        with self._db(write=True) as db:
            self._require_writable(db)
            return self._observe_in_tx(db, label, increment)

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

    # -------------------------------------------------- overflow diagnostics

    def _require_diagnostics_quota(self):
        # The diagnostic API is only part of the supported quota band; larger
        # legacy limits keep the pre-diagnostics API behavior.
        if not 0 <= self.limit <= HANDOFF_LIMIT_MAX:
            raise ValueError(
                'overflow diagnostics support limits in 0..%d' % HANDOFF_LIMIT_MAX)

    def _build_window_report(self, db, window_id):
        window = db.execute(
            'SELECT capacity, weight, error FROM diag_windows WHERE window_id=?',
            (window_id,)).fetchone()
        if window is None:
            raise ValueError('unknown overflow window id')
        capacity, weight_text, error_text = window
        weight, error = int(weight_text), int(error_text)
        # Weighted Misra-Gries theorem: the total compaction error E is at most
        # W/(capacity+1), so it already obeys the W//capacity interval width
        # rule and is the exact upper bound for every unlisted label.
        labels = db.execute(
            'SELECT label, count FROM diag_window_labels WHERE window_id=? '
            'ORDER BY label', (window_id,)).fetchall()
        bounds = {}
        for label, count_text in labels:
            lower = int(count_text)
            upper = min(weight, lower + error)
            bounds[label] = (lower, upper)
        return {
            'window_id': window_id,
            'capacity': capacity,
            'source_ids': (self._identity_value(db),),
            'weight': weight,
            'bounds': bounds,
            'omitted_upper': error,
        }

    def open_overflow_window(self, window_id, capacity=32):
        """Open one caller-bounded diagnostic window on overflow labels.

        The window is delimited explicitly by open/close calls rather than by
        the machine clock.  Window ids are strictly increasing; the most
        recently closed window remains readable (its id may be replayed after
        a reopen) until the next window opens.
        """
        self._require_diagnostics_quota()
        _check_positive_int64(window_id, 'window_id')
        if not _strict_int(capacity) or not MIN_WINDOW_CAPACITY <= capacity <= MAX_WINDOW_CAPACITY:
            raise ValueError('capacity must be an integer in 4..64')
        with self._db(write=True) as db:
            self._require_writable(db)
            if db.execute(
                    "SELECT 1 FROM diag_windows WHERE status='open' LIMIT 1"
                    ).fetchone() is not None:
                raise ValueError('an overflow window is already open')
            prior = db.execute(
                'SELECT window_id FROM diag_windows ORDER BY window_id DESC LIMIT 1'
                ).fetchone()
            if prior is not None and window_id <= prior[0]:
                raise ValueError('window_id must be strictly increasing')
            # Opening replaces the previous closed window wholesale; only one
            # window's bounded summary is ever persisted.
            db.execute('DELETE FROM diag_window_labels')
            db.execute('DELETE FROM diag_windows')
            db.execute(
                'INSERT INTO diag_windows (window_id, status, capacity, weight, error) '
                "VALUES (?, 'open', ?, '0', '0')", (window_id, capacity))

    def close_overflow_window(self, window_id):
        """Close the open window and return its bounded single-library report.

        A window already sealed or handoff-closed stays closeable and readable:
        only the write entries are refused after a handoff, so diagnostics
        accumulated before the seal survive decommissioning.
        """
        _check_positive_int64(window_id, 'window_id')
        with self._db(write=True) as db:
            window = db.execute(
                'SELECT status FROM diag_windows WHERE window_id=?',
                (window_id,)).fetchone()
            if window is None:
                raise ValueError('unknown overflow window id')
            if window[0] == 'closed':
                # Re-reading the most recently closed window returns the same
                # immutable report; any other id was already deleted.
                return self._build_window_report(db, window_id)
            db.execute(
                "UPDATE diag_windows SET status='closed' WHERE window_id=?",
                (window_id,))
            return self._build_window_report(db, window_id)

    def install_overflow_capture(self, report, threshold, total_limit, per_label_limit):
        """Install the bounded sampling configuration derived from a report.

        The report must cover this exact library, its most recently closed
        window and that window's capacity.  Budgets are not reset by a failed
        call; a successful installation replaces the previous configuration and
        drops every previously retained sample.
        """
        self._require_diagnostics_quota()
        if not isinstance(report, dict):
            raise ValueError('report must be a merged or single-library report')
        for key in ('window_id', 'capacity', 'source_ids', 'weight',
                    'bounds', 'omitted_upper'):
            if key not in report:
                raise ValueError('report is missing %r' % key)
        window_id = report['window_id']
        capacity = report['capacity']
        bounds = report['bounds']
        if not _strict_int(window_id) or window_id <= 0 or window_id > MAX_COUNT:
            raise ValueError('report window_id is not a positive int64')
        if not _strict_int(capacity) or not MIN_WINDOW_CAPACITY <= capacity <= MAX_WINDOW_CAPACITY:
            raise ValueError('report capacity is out of range')
        if not isinstance(report['source_ids'], tuple) or not report['source_ids'] \
                or not all(isinstance(source, str) for source in report['source_ids']):
            raise ValueError('report source_ids is invalid')
        if not isinstance(bounds, dict) or len(bounds) > capacity:
            raise ValueError('report bounds must hold at most capacity labels')
        for label, interval in bounds.items():
            if not isinstance(label, str) or not isinstance(interval, tuple) \
                    or len(interval) != 2:
                raise ValueError('report bounds are malformed')
            lower, upper = interval
            if not _strict_int(lower) or not _strict_int(upper) \
                    or not 0 <= lower <= upper:
                raise ValueError('report bound intervals are malformed')
        if not _strict_int(report['weight']) or report['weight'] < 0:
            raise ValueError('report weight must be a nonnegative integer')
        if not _strict_int(report['omitted_upper']) or report['omitted_upper'] < 0:
            raise ValueError('report omitted_upper must be a nonnegative integer')
        if not _strict_int(threshold) or threshold <= 0:
            raise ValueError('threshold must be a positive integer')
        if not _strict_int(total_limit) or not _strict_int(per_label_limit):
            raise ValueError('limits must be integers')
        if not 1 <= per_label_limit <= total_limit <= MAX_CAPTURE_LIMIT:
            raise ValueError(
                'require 1 <= per_label_limit <= total_limit <= %d' % MAX_CAPTURE_LIMIT)

        with self._db(write=True) as db:
            self._require_writable(db)
            identity = self._identity_value(db)
            if identity not in report['source_ids']:
                raise ValueError('report does not cover this library')
            window = db.execute(
                'SELECT window_id, status, capacity FROM diag_windows '
                'ORDER BY window_id DESC LIMIT 1').fetchone()
            if window is None or window[1] != 'closed':
                raise ValueError('no closed window matches the report')
            latest_window_id, _, latest_capacity = window
            if window_id != latest_window_id or capacity != latest_capacity:
                raise ValueError('report does not match the latest closed window')
            installed = db.execute(
                'SELECT window_id FROM diag_capture WHERE id=1').fetchone()
            if installed is not None and window_id <= installed[0]:
                # Each window installs at most once; older ids are refused too.
                raise ValueError('this window already has or predates a capture')

            # One transaction replaces configuration, certified lower bounds
            # and any samples from the previous installation.
            db.execute('DELETE FROM diag_capture_samples')
            db.execute('DELETE FROM diag_capture_used')
            db.execute('DELETE FROM diag_capture_bounds')
            db.execute('DELETE FROM diag_capture')
            db.execute(
                'INSERT INTO diag_capture (id, window_id, capacity, threshold, '
                'total_limit, per_label_limit, used_total) '
                'VALUES (1, ?, ?, ?, ?, ?, 0)',
                (window_id, capacity, str(threshold), total_limit, per_label_limit))
            db.executemany(
                'INSERT INTO diag_capture_bounds (label, lower) VALUES (?, ?)',
                [(label, str(interval[0])) for label, interval in bounds.items()])

    def observe_with_sample(self, window_id, label, increment, payload):
        """Count one observation and conditionally retain a diagnostic sample.

        Returns ``(observe_result, status)``.  The count always follows the
        normal observe rules and budget refusals only suppress the sample; a
        failed count rolls back the whole transaction, so no budget is consumed
        and no sample is left behind.
        """
        _check_positive_int64(window_id, 'window_id')
        _check_label(label)
        if not _strict_int(increment) or not 1 <= increment <= MAX_COUNT:
            raise ValueError('invalid increment')
        if type(payload) is not bytes or not 1 <= len(payload) <= MAX_SAMPLE_BYTES:
            raise ValueError('payload must be 1..%d bytes' % MAX_SAMPLE_BYTES)

        with self._db(write=True) as db:
            self._require_writable(db)
            config = db.execute(
                'SELECT window_id, threshold, total_limit, per_label_limit, '
                'used_total FROM diag_capture WHERE id=1').fetchone()
            # 1. No matching (current) capture window: count, never sample.
            if config is None or config[0] != window_id:
                result = self._observe_in_tx(db, label, increment)
                return result, 'stale_window'

            _, threshold_text, total_limit, per_label_limit, used_total = config
            # The counting core decides admittance; only its overflow result
            # (None) can ever carry an overflow diagnostic sample.
            result = self._observe_in_tx(db, label, increment)
            if result is not None:
                # 2. This observation entered the active series.
                return result, 'not_overflow'

            # 3. Certification needs a listed label whose lower bound reaches
            #    the configured threshold.
            bound = db.execute(
                'SELECT lower FROM diag_capture_bounds WHERE label=?',
                (label,)).fetchone()
            if bound is None or int(bound[0]) < int(threshold_text):
                return result, 'not_certified'
            # 4. Total budget first, then the per-label budget (fixed order).
            if used_total >= total_limit:
                return result, 'capture_budget'
            label_used = db.execute(
                'SELECT used FROM diag_capture_used WHERE label=?',
                (label,)).fetchone()
            label_used = 0 if label_used is None else label_used[0]
            if label_used >= per_label_limit:
                return result, 'label_budget'
            # 5. Certified and within both budgets: retain exactly one sample.
            db.execute(
                'INSERT INTO diag_capture_samples (window_id, label, payload) '
                'VALUES (?, ?, ?)', (window_id, label, payload))
            db.execute(
                'INSERT INTO diag_capture_used (label, used) VALUES (?, 1) '
                'ON CONFLICT(label) DO UPDATE SET used = used + 1',
                (label,))
            db.execute(
                'UPDATE diag_capture SET used_total = used_total + 1 WHERE id=1')
            return result, 'captured'

    def read_overflow_samples(self, window_id):
        """Return the current configuration's samples in submission order."""
        _check_positive_int64(window_id, 'window_id')
        with self._db() as db:
            config = db.execute(
                'SELECT window_id FROM diag_capture WHERE id=1').fetchone()
            if config is None or config[0] != window_id:
                raise ValueError('no active capture for this window id')
            rows = db.execute(
                'SELECT label, payload FROM diag_capture_samples '
                'WHERE window_id=? ORDER BY seq', (window_id,)).fetchall()
            return tuple((label, payload) for label, payload in rows)


def _validated_report(report):
    if not isinstance(report, dict):
        raise ValueError('each report must be a report dictionary')
    for key in ('window_id', 'capacity', 'source_ids', 'weight',
                'bounds', 'omitted_upper'):
        if key not in report:
            raise ValueError('report is missing %r' % key)
    window_id = report['window_id']
    capacity = report['capacity']
    if not _strict_int(window_id) or window_id <= 0 or window_id > MAX_COUNT:
        raise ValueError('report window_id is not a positive int64')
    if not _strict_int(capacity) or not MIN_WINDOW_CAPACITY <= capacity <= MAX_WINDOW_CAPACITY:
        raise ValueError('report capacity is out of range')
    source_ids = report['source_ids']
    if not isinstance(source_ids, tuple) or not source_ids \
            or not all(isinstance(source, str) for source in source_ids):
        raise ValueError('report source_ids must be a nonempty tuple of strings')
    if not _strict_int(report['weight']) or report['weight'] < 0:
        raise ValueError('report weight must be a nonnegative integer')
    if not _strict_int(report['omitted_upper']) or report['omitted_upper'] < 0:
        raise ValueError('report omitted_upper must be a nonnegative integer')
    bounds = report['bounds']
    if not isinstance(bounds, dict) or len(bounds) > capacity:
        raise ValueError('report bounds must hold at most capacity labels')
    for label, interval in bounds.items():
        if not isinstance(label, str) or not isinstance(interval, tuple) or len(interval) != 2:
            raise ValueError('report bounds are malformed')
        lower, upper = interval
        if not _strict_int(lower) or not _strict_int(upper) \
                or not 0 <= lower <= upper <= report['weight']:
            raise ValueError('report bound intervals are malformed')
    return report


def merge_overflow_reports(reports, *, expected_sources):
    """Merge 1..8 single-library reports into one bounded aggregate report.

    Every source on the operator roster must contribute exactly one report;
    all reports must share the window id and capacity.  Bounds are combined by
    exact integer addition and the merged bounded summary is re-compacted in
    the same Misra-Gries sense, so every listed interval stays within
    ``weight // capacity`` width and every unlisted label is honestly covered
    by ``omitted_upper`` even though its total may exceed int64.
    """
    if not isinstance(reports, (list, tuple)) or not reports:
        raise ValueError('reports must be a nonempty sequence')
    if len(reports) > MAX_MERGED_REPORTS:
        raise ValueError('at most %d reports can be merged' % MAX_MERGED_REPORTS)
    if not isinstance(expected_sources, (list, tuple, set, frozenset)) \
            or not expected_sources:
        raise ValueError('expected_sources must be a nonempty sequence of ids')
    roster = list(expected_sources)
    if not all(isinstance(source, str) for source in roster) \
            or len(set(roster)) != len(roster):
        raise ValueError('expected_sources must be distinct library ids')
    if len(roster) > MAX_MERGED_REPORTS:
        raise ValueError('at most %d sources are supported' % MAX_MERGED_REPORTS)

    checked = [_validated_report(report) for report in reports]
    window_id = checked[0]['window_id']
    capacity = checked[0]['capacity']
    for report in checked[1:]:
        if report['window_id'] != window_id:
            raise ValueError('reports mix different window ids')
        if report['capacity'] != capacity:
            raise ValueError('reports mix different capacities')

    seen_sources = []
    for report in checked:
        if len(report['source_ids']) != 1:
            raise ValueError('only single-library reports can be merged')
        seen_sources.append(report['source_ids'][0])
    if len(seen_sources) != len(set(seen_sources)):
        raise ValueError('duplicate source reports')
    roster_set = set(roster)
    if set(seen_sources) != roster_set or len(seen_sources) != len(roster_set):
        raise ValueError('reports must match the expected source roster exactly')

    weight = sum(report['weight'] for report in checked)
    # Merge the component summaries: d_x is the sum of per-source lower
    # bounds (0 when unlisted there); E0 is the sum of their compaction
    # errors.  This union may hold more than capacity labels, so it is
    # re-compacted with the same weighted Misra-Gries step until at most
    # capacity labels remain.  Each prune removes exactly (capacity+1)*delta
    # weight, so the accumulated error keeps (capacity+1)*E <= weight and the
    # final summary is a valid bounded summary of the aggregate stream.
    lower_sums = {}
    for report in checked:
        for label, (lower, upper) in report['bounds'].items():
            lower_sums[label] = lower_sums.get(label, 0) + lower
    error = sum(report['omitted_upper'] for report in checked)

    summary = dict(lower_sums)
    while len(summary) > capacity:
        delta = min(summary.values())
        error += delta
        pruned = {}
        for label, lower in summary.items():
            remaining = lower - delta
            if remaining > 0:
                pruned[label] = remaining
        summary = pruned

    omitted_upper = error
    bounds = {
        label: (lower, min(weight, lower + error))
        for label, lower in sorted(summary.items())
    }

    return {
        'window_id': window_id,
        'capacity': capacity,
        'source_ids': tuple(sorted(roster_set)),
        'weight': weight,
        'bounds': bounds,
        'omitted_upper': omitted_upper,
    }


# ===========================================================================
# Persistent buffer feeding one packet to two independent Counter ledgers.
# ===========================================================================

SPOOL_NAME_MAX_BYTES = 32
SPOOL_PRODUCER_MAX = 8
SPOOL_DESTINATION_COUNT = 2
SPOOL_WINDOW_MIN = 1
SPOOL_WINDOW_MAX = 32
SPOOL_DRAIN_LIMIT_MIN = 1
SPOOL_DRAIN_LIMIT_MAX = 32
SPOOL_OBSERVATIONS_MIN = 1
SPOOL_OBSERVATIONS_MAX = 32


def _check_spool_name(name, what):
    if not isinstance(name, str) or not name:
        raise ValueError('%s must be a nonempty UTF-8 string' % what)
    if len(name.encode('utf-8')) > SPOOL_NAME_MAX_BYTES:
        raise ValueError('%s must be at most %d UTF-8 bytes'
                         % (what, SPOOL_NAME_MAX_BYTES))
    return name


def _validate_spool_observations(observations):
    """Validate a cached packet against the same input rules as observe()."""
    if isinstance(observations, (str, bytes)) or \
            not isinstance(observations, (tuple, list)) or \
            not SPOOL_OBSERVATIONS_MIN <= len(observations) <= SPOOL_OBSERVATIONS_MAX:
        raise ValueError('observations must be a tuple of 1..32 '
                         '(label, increment) pairs')
    normalized = []
    for item in observations:
        if not isinstance(item, (tuple, list)) or len(item) != 2:
            raise ValueError('each observation must be a (label, increment) pair')
        label, increment = item
        _check_label(label)
        if not _strict_int(increment) or not 1 <= increment <= MAX_COUNT:
            raise ValueError('invalid increment')
        normalized.append((label, increment))
    return tuple(normalized)


def _encode_packet(observations):
    return json.dumps([[label, increment] for label, increment in observations],
                      ensure_ascii=False, separators=(',', ':'))


def _encode_receipt(receipt):
    return json.dumps([[label, generation] for label, generation in receipt],
                      ensure_ascii=False, separators=(',', ':'))


class MetricSpool:
    """Durable per-producer packet buffer with two independent delivery ledgers.

    The spool database only keeps packets inside each producer's credit window
    plus the receipts of packets not yet released; releasing a contiguous
    prefix deletes every packet and receipt in it (and the small exactly-once
    markers in the target databases).  Each packet is applied to a target in
    that target's own single transaction together with a persistent delivery
    marker keyed by this spool's identity, so concurrent drainers and retries
    after process exit apply every packet to every target at most once.
    """

    def __init__(self, path, *, destinations, producers, window=16):
        if not _strict_int(window) or \
                not SPOOL_WINDOW_MIN <= window <= SPOOL_WINDOW_MAX:
            raise ValueError('window must be an integer in 1..%d'
                             % SPOOL_WINDOW_MAX)
        if not isinstance(destinations, dict) or \
                len(destinations) != SPOOL_DESTINATION_COUNT:
            raise ValueError('destinations must be a dict with exactly two '
                             'distinctly named Counters')

        dest_items = []
        target_real_paths = set()
        for name, counter in destinations.items():
            _check_spool_name(name, 'destination name')
            if not isinstance(counter, Counter):
                raise ValueError('destination %r must be an open Counter' % name)
            if not _strict_int(counter.limit) or \
                    not 0 <= counter.limit <= HANDOFF_LIMIT_MAX:
                raise ValueError('destination %r limit must be an integer in '
                                 '0..%d' % (name, HANDOFF_LIMIT_MAX))
            real_path = os.path.realpath(counter.path)
            if real_path in target_real_paths:
                raise ValueError('the two destinations must be different '
                                 'database files')
            target_real_paths.add(real_path)
            dest_items.append((name, counter, real_path))

        if isinstance(producers, (str, bytes)) or \
                not isinstance(producers, (tuple, list)) or \
                not 1 <= len(producers) <= SPOOL_PRODUCER_MAX:
            raise ValueError('producers must be a tuple of 1..%d distinct '
                             'names' % SPOOL_PRODUCER_MAX)
        producer_names = []
        seen_producers = set()
        for producer in producers:
            _check_spool_name(producer, 'producer name')
            if producer in seen_producers:
                raise ValueError('producer names must be distinct')
            seen_producers.add(producer)
            producer_names.append(producer)

        if not isinstance(path, (str, os.PathLike)):
            raise ValueError('path must be a filesystem path')
        self.path = os.path.realpath(os.fspath(path))
        if self.path in target_real_paths:
            raise ValueError('the spool database must be a different file from '
                             'both destination databases')

        self.window = window
        self.producer_names = tuple(producer_names)
        self._producer_set = set(producer_names)
        self.destinations = dict(destinations)
        self._destination_names = tuple(name for name, _, _ in dest_items)
        self._destination_set = set(self._destination_names)
        self.spool_identity = None

        # Open or create the spool schema and reconcile the persisted config.
        with self._db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS spool_config ('
                       'id INTEGER PRIMARY KEY CHECK(id=1), '
                       'spool_identity TEXT NOT NULL, window INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS spool_producers ('
                       'name TEXT PRIMARY KEY) WITHOUT ROWID')
            db.execute('CREATE TABLE IF NOT EXISTS spool_destinations ('
                       'name TEXT PRIMARY KEY, target_identity TEXT NOT NULL, '
                       'target_path TEXT NOT NULL, target_limit INTEGER NOT NULL)'
                       ' WITHOUT ROWID')
            db.execute('CREATE TABLE IF NOT EXISTS spool_state ('
                       'producer TEXT PRIMARY KEY, released INTEGER NOT NULL '
                       'DEFAULT 0) WITHOUT ROWID')
            db.execute('CREATE TABLE IF NOT EXISTS spool_packets ('
                       'producer TEXT NOT NULL, seq INTEGER NOT NULL, '
                       'observations TEXT NOT NULL, '
                       'PRIMARY KEY (producer, seq)) WITHOUT ROWID')
            db.execute('CREATE TABLE IF NOT EXISTS spool_apply ('
                       'destination TEXT NOT NULL, producer TEXT NOT NULL, '
                       'applied INTEGER NOT NULL DEFAULT 0, '
                       'PRIMARY KEY (destination, producer)) WITHOUT ROWID')
            db.execute('CREATE TABLE IF NOT EXISTS spool_receipts ('
                       'destination TEXT NOT NULL, producer TEXT NOT NULL, '
                       'seq INTEGER NOT NULL, receipt TEXT NOT NULL, '
                       'PRIMARY KEY (destination, producer, seq)) WITHOUT ROWID')

            config = db.execute(
                'SELECT spool_identity, window FROM spool_config WHERE id=1'
            ).fetchone()
            stored_producers = {row[0] for row in
                                db.execute('SELECT name FROM spool_producers')}
            stored_destinations = {
                row[0]: (row[1], row[2], row[3])
                for row in db.execute(
                    'SELECT name, target_identity, target_path, target_limit '
                    'FROM spool_destinations')
            }

            if config is None:
                self.spool_identity = uuid.uuid4().hex
                db.execute('INSERT INTO spool_config (id, spool_identity, window) '
                           'VALUES (1, ?, ?)', (self.spool_identity, window))
                db.executemany('INSERT INTO spool_producers (name) VALUES (?)',
                               [(name,) for name in self.producer_names])
                for producer in self.producer_names:
                    db.execute('INSERT INTO spool_state (producer, released) '
                               'VALUES (?, 0)', (producer,))
                    for name in self._destination_names:
                        db.execute('INSERT INTO spool_apply '
                                   '(destination, producer, applied) VALUES (?, ?, 0)',
                                   (name, producer))
                bindings = []
                for name, counter, real_path in dest_items:
                    identity = self._read_target_identity(counter)
                    bindings.append((name, identity, real_path, counter.limit))
                db.executemany(
                    'INSERT INTO spool_destinations '
                    '(name, target_identity, target_path, target_limit) '
                    'VALUES (?, ?, ?, ?)', bindings)
                fresh = True
            else:
                self.spool_identity, stored_window = config
                if stored_window != window:
                    raise ValueError(
                        'window %r differs from the persisted window %r'
                        % (window, stored_window))
                if stored_producers != self._producer_set or \
                        len(stored_producers) != len(self.producer_names):
                    raise ValueError(
                        'producer set differs from the persisted configuration')
                if set(stored_destinations) != self._destination_set:
                    raise ValueError(
                        'destination name set differs from the persisted '
                        'configuration')
                for name, counter, _real_path in dest_items:
                    target_identity = self._read_target_identity(counter)
                    bound_identity, _bound_path, bound_limit = \
                        stored_destinations[name]
                    if target_identity != bound_identity:
                        raise SpoolError(
                            'target_conflict',
                            'destination %r is now bound to a different '
                            'database identity' % name)
                    if bound_limit != counter.limit:
                        raise ValueError(
                            'destination %r limit differs from the persisted '
                            'binding' % name)
                fresh = False

        # Target-side exclusivity marker.  This is a separate database, so it
        # is registered after the spool configuration commits; a target file
        # already serving another spool is refused.
        for name, counter, _real_path in dest_items:
            self._register_target_binding(name, counter)

    @contextmanager
    def _db(self, *, write=False):
        # Short connections per operation keep no lock across callbacks or
        # user code; the busy timeout rides out concurrent processes.
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def _read_target_identity(counter):
        with closing(sqlite3.connect(counter.path, timeout=2)) as tdb:
            row = tdb.execute(
                'SELECT identity FROM db_identity WHERE id=1').fetchone()
        if row is None:
            raise ValueError('destination database has no persistent identity; '
                             'open it with Counter first')
        return row[0]

    def _register_target_binding(self, name, counter):
        with counter._db(write=True) as tdb:
            tdb.execute(
                'CREATE TABLE IF NOT EXISTS spool_targets ('
                'spool_id TEXT PRIMARY KEY, spool_path TEXT NOT NULL, '
                'dest_name TEXT NOT NULL) WITHOUT ROWID')
            own = tdb.execute(
                'SELECT 1 FROM spool_targets WHERE spool_id=?',
                (self.spool_identity,)).fetchone()
            if own is None:
                other = tdb.execute(
                    'SELECT spool_id FROM spool_targets').fetchone()
                if other is not None and other[0] != self.spool_identity:
                    raise SpoolError(
                        'target_conflict',
                        'target database %r is already bound to another spool'
                        % counter.path)
                tdb.execute(
                    'INSERT INTO spool_targets (spool_id, spool_path, dest_name) '
                    'VALUES (?, ?, ?)',
                    (self.spool_identity, self.path, name))
            else:
                tdb.execute(
                    'UPDATE spool_targets SET spool_path=?, dest_name=? '
                    'WHERE spool_id=?',
                    (self.path, name, self.spool_identity))

    def _check_producer(self, producer):
        if not isinstance(producer, str) or producer not in self._producer_set:
            raise ValueError('unknown producer: %r' % (producer,))

    def _applied_position(self, db, destination, producer):
        row = db.execute(
            'SELECT applied FROM spool_apply WHERE destination=? AND producer=?',
            (destination, producer)).fetchone()
        return row[0] if row is not None else 0

    # ------------------------------------------------------------- buffering

    def put(self, producer, seq, observations):
        """Cache one whole packet for a producer.

        Returns ``'queued'`` for a new packet, ``'duplicate'`` for a
        still-buffered identical re-delivery, and ``'released'`` for a legal
        seq at or below the producer's released position.  Same seq with
        different content raises ``SpoolError('packet_conflict')``; a seq past
        the credit window raises ``SpoolError('outside_window')``.
        """
        self._check_producer(producer)
        _check_positive_int64(seq, 'seq')
        normalized = _validate_spool_observations(observations)
        payload = _encode_packet(normalized)

        with self._db(write=True) as db:
            released = db.execute(
                'SELECT released FROM spool_state WHERE producer=?',
                (producer,)).fetchone()[0]
            if seq <= released:
                # The prefix was confirmed and cleaned; no old packet is kept
                # and content is intentionally not compared.
                return 'released'
            if seq > released + self.window:
                raise SpoolError(
                    'outside_window',
                    'seq %d is outside the window %d..%d after released=%d'
                    % (seq, released + 1, released + self.window, released))
            existing = db.execute(
                'SELECT observations FROM spool_packets '
                'WHERE producer=? AND seq=?', (producer, seq)).fetchone()
            if existing is not None:
                if existing[0] == payload:
                    return 'duplicate'
                raise SpoolError(
                    'packet_conflict',
                    'same (producer=%r, seq=%d) carries different observations'
                    % (producer, seq))
            db.execute(
                'INSERT INTO spool_packets (producer, seq, observations) '
                'VALUES (?, ?, ?)', (producer, seq, payload))
            return 'queued'

    # -------------------------------------------------------------- delivery

    def _apply_packet_to_target(self, counter, producer, seq, payload):
        """Apply one cached packet to one Counter in a single target tx.

        The target-side marker makes the application exactly-once across
        concurrent drainers and process exits; the marker carries the
        receipt captured at the real apply so a crash between the target
        commit and the spool record can recover the exact generations.
        Returns ``(applied_here, receipt_tuple)``.
        """
        observations = tuple(
            (label, increment) for label, increment in json.loads(payload))
        marker_args = (self.spool_identity, producer, seq)
        with counter._db(write=True) as tdb:
            # Raises HandoffError(source_frozen/source_closed) before any
            # packet work; the packet transaction then rolls back untouched.
            counter._require_writable(tdb)
            tdb.execute(
                'CREATE TABLE IF NOT EXISTS spool_delivery_markers ('
                'spool_id TEXT NOT NULL, producer TEXT NOT NULL, seq INTEGER '
                'NOT NULL, receipt TEXT NOT NULL, PRIMARY KEY '
                '(spool_id, producer, seq)) WITHOUT ROWID')
            marked = tdb.execute(
                'SELECT receipt FROM spool_delivery_markers '
                'WHERE spool_id=? AND producer=? AND seq=?',
                marker_args).fetchone()
            if marked is not None:
                receipt = tuple(
                    (label, generation)
                    for label, generation in json.loads(marked[0]))
                return False, receipt

            receipt = []
            for label, increment in observations:
                admitted = counter._observe_in_tx(tdb, label, increment)
                if admitted is None:
                    # The observation wrote the shared overflow; the diagnostic
                    # window contribution (if any) is part of this same tx.
                    receipt.append((label, None))
                else:
                    generation = tdb.execute(
                        'SELECT generation FROM counters WHERE label=?',
                        (label,)).fetchone()[0]
                    receipt.append((label, generation))
            receipt_text = _encode_receipt(receipt)
            tdb.execute(
                'INSERT INTO spool_delivery_markers '
                '(spool_id, producer, seq, receipt) VALUES (?, ?, ?, ?)',
                (*marker_args, receipt_text))
        return True, receipt

    def drain(self, destination, producer, limit=32, *, after_apply=None):
        """Forward contiguous packets for one destination/producer.

        Returns ``(through, blocked)``.  ``through`` is the destination's
        persisted contiguous committed position.  ``blocked`` is
        ``'gap'`` (next seq not cached), ``'count_overflow'`` (a count or
        generation ceiling rejected the whole packet atomically),
        ``'source_frozen'`` / ``'source_closed'`` (the target handoff
        lifecycle), or ``None`` when the per-call packet limit was reached.
        """
        if destination not in self._destination_set:
            raise ValueError('unknown destination: %r' % (destination,))
        self._check_producer(producer)
        if not _strict_int(limit) or \
                not SPOOL_DRAIN_LIMIT_MIN <= limit <= SPOOL_DRAIN_LIMIT_MAX:
            raise ValueError('limit must be an integer in 1..%d'
                             % SPOOL_DRAIN_LIMIT_MAX)
        if after_apply is not None and not callable(after_apply):
            raise ValueError('after_apply must be callable')

        counter = self.destinations[destination]
        submitted = 0
        while True:
            if submitted >= limit:
                with self._db() as db:
                    through = self._applied_position(db, destination, producer)
                return through, None

            with self._db() as db:
                through = self._applied_position(db, destination, producer)
                next_seq = through + 1
                packet = db.execute(
                    'SELECT observations FROM spool_packets '
                    'WHERE producer=? AND seq=?',
                    (producer, next_seq)).fetchone()

            if packet is None:
                # No next packet: never skip ahead, even if later seqs are
                # already buffered for this producer.
                return through, 'gap'

            try:
                applied_here, receipt = self._apply_packet_to_target(
                    counter, producer, next_seq, packet[0])
            except HandoffError as exc:
                if exc.reason == 'source_frozen':
                    return through, 'source_frozen'
                if exc.reason == 'source_closed':
                    return through, 'source_closed'
                raise
            except OverflowError:
                # The target transaction rolled the whole packet back: no
                # count, generation, diagnostic, marker or position change.
                return through, 'count_overflow'

            # The target result is public; now durably record the receipt and
            # advance the contiguous position in the spool.  The upsert is
            # idempotent so a concurrent drainer that recovered the marker
            # converges on the same row.
            with self._db(write=True) as db:
                db.execute(
                    'INSERT INTO spool_receipts '
                    '(destination, producer, seq, receipt) VALUES (?, ?, ?, ?) '
                    'ON CONFLICT(destination, producer, seq) DO UPDATE SET '
                    'receipt=excluded.receipt',
                    (destination, producer, next_seq,
                     _encode_receipt(receipt)))
                current = self._applied_position(db, destination, producer)
                if current < next_seq:
                    db.execute(
                        'UPDATE spool_apply SET applied=? '
                        'WHERE destination=? AND producer=?',
                        (next_seq, destination, producer))
            submitted += 1

            # Runs only for the call whose target transaction actually made
            # the packet book.  No transaction or lock is held here and the
            # callback must not touch these databases; a raise propagates
            # unchanged while the committed result stays recoverable.
            if applied_here and after_apply is not None:
                after_apply(destination, producer, next_seq)

    # ------------------------------------------------------------- receipts

    def progress(self, producer):
        """Return ``{'released': r, 'applied': {destination: position}}``."""
        self._check_producer(producer)
        with self._db() as db:
            released = db.execute(
                'SELECT released FROM spool_state WHERE producer=?',
                (producer,)).fetchone()[0]
            applied = {
                name: self._applied_position(db, name, producer)
                for name in self._destination_names
            }
        return {'released': released, 'applied': applied}

    def receipt(self, producer, seq):
        """Return the persisted per-target receipts for an unreleased packet.

        Shape: ``{destination: ((label, generation_or_none), ...)}`` in
        packet order.  Raises ``SpoolError('pending')`` until both targets
        committed, and ``SpoolError('released')`` once the prefix was
        released and cleaned.
        """
        self._check_producer(producer)
        _check_positive_int64(seq, 'seq')
        with self._db() as db:
            released = db.execute(
                'SELECT released FROM spool_state WHERE producer=?',
                (producer,)).fetchone()[0]
            if seq <= released:
                raise SpoolError('released')
            result = {}
            for name in self._destination_names:
                row = db.execute(
                    'SELECT receipt FROM spool_receipts '
                    'WHERE destination=? AND producer=? AND seq=?',
                    (name, producer, seq)).fetchone()
                if row is None:
                    raise SpoolError('pending')
                result[name] = tuple(
                    (label, generation)
                    for label, generation in json.loads(row[0]))
        return result

    # -------------------------------------------------------------- release

    def _delete_target_markers(self, counter, producer, through):
        """Remove exactly-once markers for a released prefix (retryable)."""
        with counter._db(write=True) as tdb:
            tdb.execute(
                'DELETE FROM spool_delivery_markers '
                'WHERE spool_id=? AND producer=? AND seq<=?',
                (self.spool_identity, producer, through))

    def release(self, producer, through):
        """Release a contiguous receipt-confirmed prefix.

        Both targets must already have committed through ``through``;
        otherwise ``SpoolError('not_delivered')`` is raised and no credit or
        packet is removed.  Releasing the current or an earlier position is
        idempotent and returns the current released position.
        """
        self._check_producer(producer)
        if not _strict_int(through) or through < 0:
            raise ValueError('through must be a nonnegative integer position')

        with self._db(write=True) as db:
            released = db.execute(
                'SELECT released FROM spool_state WHERE producer=?',
                (producer,)).fetchone()[0]
            if through > released:
                for name in self._destination_names:
                    applied = self._applied_position(db, name, producer)
                    if applied < through:
                        raise SpoolError(
                            'not_delivered',
                            'destination %r has only committed through %d'
                            % (name, applied))
                db.execute(
                    'UPDATE spool_state SET released=? WHERE producer=?',
                    (through, producer))
                db.execute(
                    'DELETE FROM spool_receipts WHERE producer=? AND seq<=?',
                    (producer, through))
                db.execute(
                    'DELETE FROM spool_packets WHERE producer=? AND seq<=?',
                    (producer, through))
                new_released = through
            else:
                new_released = released

        # Bounded cleanup of target-side markers.  This is spool bookkeeping
        # on our own marker table; the call is idempotent so a failure here
        # is retried by replaying release().
        for counter in self.destinations.values():
            self._delete_target_markers(counter, producer, new_released)
        return new_released
