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
#
# All state lives in one local SQLite database; only the Python standard library
# is used.  Every write entry point takes a short BEGIN IMMEDIATE transaction;
# sequence numbers (generations and frame ids) are allocated inside that
# transaction, so a failed call never consumes an id or mutates counts.

import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


MAX_COUNT = 2**63 - 1          # signed 64-bit per-count / overflow ceiling
MAX_GENERATION = MAX_COUNT     # generations and frame ids are positive int64
RETIREMENT_BACKLOG_LIMIT = 64  # unreleased retired generations kept per library
MAX_PAGE_SIZE = 64
MAX_LABEL_BYTES = 128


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
            retired = sum(row[0] for row in db.execute(
                'SELECT end_count FROM retired').fetchall())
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
