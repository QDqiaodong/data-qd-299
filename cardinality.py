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
# New in this version:
#   MetricArchive(path, *, sources) with ArchiveError(.reason)
#     - ordered-by-tick archive of paged Counter frames for 1..8 named sources,
#       out-of-order late fills with frame-id/generation chain checks, a
#       64-tick advance() retention window and check() continuous-threshold
#       breach/clear/unknown judgement.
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

import hashlib
import json
import os
import re
import sqlite3
import struct
import uuid
import zlib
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

# Cross-node frame archive (MetricArchive).
ARCHIVE_SOURCE_MIN = 1
ARCHIVE_SOURCE_MAX = 8
ARCHIVE_SOURCE_NAME_MAX_BYTES = 32
ARCHIVE_RETENTION_TICKS = 64   # usable window after advance(L): [L-63, L]
ARCHIVE_MAX_ACTIVE_ROWS = 16384
ARCHIVE_MAX_RETIRED_ROWS = 64
ARCHIVE_PAGE_MAX_ROWS = MAX_PAGE_SIZE
ARCHIVE_CANONICAL_MAGIC = b'MA1'

# Routed namespace migration (RoutedCounter).
ROUTER_SHARD_COUNT = 2
ROUTER_SHARD_NAME_MAX_BYTES = 32
ROUTER_ROUTES_MIN = 1
ROUTER_ROUTES_MAX = 8
NAMESPACE_MIN_CHARS = 1
NAMESPACE_MAX_CHARS = 16
NAMESPACE_RE = re.compile(r'^[a-z][a-z0-9_-]{0,15}\Z')
MANAGED_LABEL_SEP = '/'
MOVE_MAX_MEMBERS = 256
MOVE_STEP_LIMIT_MIN = 1
MOVE_STEP_LIMIT_MAX = 32
MOVE_PHASE_PREPARING = 'preparing'
MOVE_PHASE_CANCELLING = 'cancelling'


def _check_namespace(name):
    """Validate a managed namespace name (1..16 strict grammar chars)."""
    if not isinstance(name, str) or not NAMESPACE_RE.match(name):
        raise ValueError(
            'namespace must be 1..16 lowercase ASCII letters, digits, '
            "underscore or hyphen, starting with a letter: %r" % (name,))
    return name


def _check_shard_name(name):
    if not isinstance(name, str) or not name:
        raise ValueError('shard name must be a nonempty UTF-8 string')
    if len(name.encode('utf-8')) > ROUTER_SHARD_NAME_MAX_BYTES:
        raise ValueError('shard name must be at most %d UTF-8 bytes'
                         % ROUTER_SHARD_NAME_MAX_BYTES)
    return name


def _split_managed_label(label):
    """Split ``namespace/suffix`` at the first slash and validate both parts.

    The whole label still passes the original Counter label rule
    (nonempty, at most 128 UTF-8 bytes); only the prefix must satisfy the
    strict namespace grammar and the suffix must be nonempty.
    """
    _check_label(label)
    slash = label.find(MANAGED_LABEL_SEP)
    if slash <= 0 or slash == len(label) - 1:
        raise ValueError(
            'managed label must be "namespace/nonempty-suffix": %r' % (label,))
    namespace = label[:slash]
    _check_namespace(namespace)
    return namespace, label[slash + 1:]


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


class ArchiveError(Exception):
    """A frame archive protocol or consistency violation.

    ``reason`` is one of:
      'incomplete_frame' - a page stream ended after a non-final page without
                           the cursor-None end page
      'frame_conflict'   - the same (source, tick) was re-fed with a different
                           frame id/content fingerprint, a frame id violates
                           coordinate ordering or the evicted high-water mark,
                           or an eligible adjacent frame pair violates the
                           generation continuity rules
      'expired'          - the coordinate lies before the committed retention
                           window
      'future'           - the coordinate lies beyond the last advanced tick
    """

    def __init__(self, reason, message=None):
        self.reason = reason
        super().__init__(message or reason)


class MoveError(Exception):
    """A routed-namespace migration protocol violation.

    ``reason`` is one of:
      'shard_conflict'      - a shard name is bound to a different persistent
                              ledger identity (a same-named ledger was
                              replaced), or a ledger already joins another
                              routing set
      'move_in_progress'     - a move is active (begin_move/begin_scrape are
                              paused while one routing move is in flight)
      'too_many_members'     - the namespace has more than 256 active labels
                              at move start
      'no_capacity'          - the destination cannot reserve the whole batch
                              of slots in one step
      'not_ready'            - finish_move was called before every selected
                              label was prepared (or after cancellation)
      'sequence_exhausted'   - the destination has no enough generations or a
                              shard lacks frame ids for the skip breakpoint
                              plus the next frame
      'unknown_move'         - the move id is not the router's current move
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

            # Routed namespace migration tables.  They stay empty for a
            # Counter that never joins a RoutedCounter; the counting core is
            # then byte-for-byte the original behavior.
            #
            # move_previews: one row per prepared batch member ON THE
            # DESTINATION ledger.  Its existence is the target-side "prepared"
            # fact and Counter.preview_move reads this table using only this
            # database; ``count`` is refreshed by router observations that
            # hit the still-source label so the preview tracks committed
            # values.  Source generation is the generation fixed at
            # begin_move and never borrowed by the destination cut.
            db.execute('CREATE TABLE IF NOT EXISTS move_previews ('
                       'move_id INTEGER NOT NULL, '
                       'label TEXT NOT NULL, '
                       'source_generation INTEGER NOT NULL, '
                       'count INTEGER NOT NULL, '
                       'PRIMARY KEY (move_id, label)) WITHOUT ROWID')
            # Whole-batch slot reservations held on the destination while a
            # move is in flight.  reserved_slots is the full batch size
            # (prepared and not-yet-prepared members count); the counting
            # core subtracts the sum from the quota when admitting NEW labels.
            db.execute('CREATE TABLE IF NOT EXISTS move_slot_holds ('
                       'hold_id INTEGER PRIMARY KEY, '
                       'reserved_slots INTEGER NOT NULL)')
            # Idempotent cut markers for a crash-resumable finish_move saga.
            # The source marker payload carries the captured member counts so
            # a retry can transfer them even after the source rows are gone.
            db.execute('CREATE TABLE IF NOT EXISTS router_move_cuts ('
                       'move_id INTEGER PRIMARY KEY, '
                       'stage TEXT NOT NULL, '
                       'payload TEXT)')
            # Exclusivity binding of this ledger to exactly one RoutedCounter
            # router identity (mirrors MetricSpool's target marker).
            db.execute('CREATE TABLE IF NOT EXISTS router_bindings ('
                       'router_id TEXT PRIMARY KEY, '
                       'router_path TEXT NOT NULL, '
                       'shard_name TEXT NOT NULL) WITHOUT ROWID')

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

    def _observe_in_tx(self, db, label, increment, *, force_overflow=False):
        """Counting core running inside an already-open write transaction.

        Returns the admitted label on the active-series path and None when the
        observation wrote the shared overflow.  The overflow path is the only
        place that feeds an open diagnostic window.

        ``force_overflow`` is used by the router for labels inside a moving
        namespace that were not selected into the fixed batch: they must never
        take a source slot while the move is open, even if the quota has free
        slots.  Reservation holds (destination-side whole-batch holds) shrink
        the slot budget for ordinary new-label admission atomically here.
        """
        if force_overflow:
            overflow = db.execute('SELECT overflow FROM policy').fetchone()[0]
            db.execute('UPDATE policy SET overflow=? WHERE id=1',
                       (self._add(overflow, increment),))
            self._record_overflow_window(db, label, increment)
            return None

        row = db.execute('SELECT count FROM counters WHERE label=?', (label,)).fetchone()
        if row is not None:
            db.execute('UPDATE counters SET count=? WHERE label=?',
                       (self._add(row[0], increment), label))
            return label
        active_count = db.execute('SELECT COUNT(*) FROM counters').fetchone()[0]
        held_slots = db.execute(
            'SELECT COALESCE(SUM(reserved_slots), 0) FROM move_slot_holds'
        ).fetchone()[0]
        if active_count < self.limit - held_slots:
            generation = self._next_sequence(db, 'gen_seq')
            db.execute('INSERT INTO counters (label, count, generation) VALUES (?, ?, ?)',
                       (label, increment, generation))
            return label
        overflow = db.execute('SELECT overflow FROM policy').fetchone()[0]
        db.execute('UPDATE policy SET overflow=? WHERE id=1',
                   (self._add(overflow, increment),))
        self._record_overflow_window(db, label, increment)
        return None

    def preview_move(self, move_id, label):
        """Return ``(source_generation, latest_count)`` for a prepared move item.

        Reads only this ledger's ``move_previews`` table, so a standalone
        target Counter can serve the preview without the source ledger, the
        router database or the originating process being online.  Returns
        None when the item was never prepared, was revoked during cancel, or
        the move has already finished (the label then lives as a real active
        series on this ledger under its own new generation).
        """
        _check_positive_int64(move_id, 'move_id')
        _check_label(label)
        with self._db() as db:
            row = db.execute(
                'SELECT source_generation, count FROM move_previews '
                'WHERE move_id=? AND label=?', (move_id, label)).fetchone()
        if row is None:
            return None
        return row[0], row[1]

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


# ===========================================================================
# Cross-node frozen-frame archive with contiguous-threshold judgement.
# ===========================================================================
#
# Each MetricArchive binds 1..8 operator-maintained source names to one
# Counter each.  Frames arrive paged and possibly out of order keyed by
# (source, logical tick).  A frame's rows are canonicalized independently of
# page boundaries, fingerprinted (SHA-256 over overflow + ordered records)
# and stored as one zlib-compressed canonical blob per (source, tick): the
# repetition of long labels across the 64-tick retention window keeps the
# on-disk state bounded while every check scans only the frames an interval
# needs and extracts just the requested label's generations.  All of an
# ingest's validation and chain checks happen inside one write transaction;
# nothing is visible until the full page stream has been consumed and the
# commit lands, so a truncated feed or a process exit leaves only previously
# committed evidence.

def _check_archive_source_name(name):
    if not isinstance(name, str) or not name:
        raise ValueError('source name must be a nonempty UTF-8 string')
    byte_len = len(name.encode('utf-8'))
    if not ARCHIVE_SOURCE_NAME_MAX_BYTES >= byte_len:
        raise ValueError('source name must be at most %d UTF-8 bytes'
                         % ARCHIVE_SOURCE_NAME_MAX_BYTES)
    return name


def _encode_archive_varint(value):
    """Unsigned LEB128-style varint for canonical frame records."""
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _encode_archive_record(generation, label_bytes, count, retired):
    return (_encode_archive_varint(generation)
            + _encode_archive_varint(len(label_bytes))
            + label_bytes
            + _encode_archive_varint(count)
            + bytes((1 if retired else 0,)))


class _CanonicalReader:
    """Streaming parser for one compressed canonical frame blob.

    Compressed input is pumped through ``decompress(max_length=...)`` in
    small output pieces and records are consumed as soon as complete, so the
    live Python buffer stays at a few KiB even for a maximum-size frame.
    """

    _INPUT_CHUNK = 4096
    _OUTPUT_CHUNK = 4096
    _COMPACT_AT = 4096

    def __init__(self, blob):
        self._decoder = zlib.decompressobj()
        self._blob = blob
        self._in_pos = 0
        self._tail = b''          # compressed input left by max_length calls
        self._buf = bytearray()   # decompressed bytes not yet parsed
        self._read_pos = 0
        self._eof = False

    def _pump(self):
        """Append at most one bounded chunk of decompressed output."""
        if self._eof:
            return
        data = self._tail
        if not data:
            if self._in_pos >= len(self._blob):
                tail_output = self._decoder.flush()
                if tail_output:
                    self._buf.extend(tail_output)
                self._eof = True
                return
            data = self._blob[self._in_pos:self._in_pos + self._INPUT_CHUNK]
            self._in_pos += len(data)
        output = self._decoder.decompress(data, self._OUTPUT_CHUNK)
        if output:
            self._buf.extend(output)
        self._tail = self._decoder.unconsumed_tail
        if self._decoder.eof and not self._tail:
            tail_output = self._decoder.flush()
            if tail_output:
                self._buf.extend(tail_output)
            self._eof = True

    def _compact(self):
        if self._read_pos >= self._COMPACT_AT \
                and self._read_pos * 2 >= len(self._buf):
            del self._buf[:self._read_pos]
            self._read_pos = 0

    def _ensure(self, size):
        while len(self._buf) - self._read_pos < size:
            if self._eof:
                return False
            self._pump()
        self._compact()
        return True

    def read_exact(self, size):
        if size == 0:
            return b''
        if not self._ensure(size):
            return None
        data = bytes(self._buf[self._read_pos:self._read_pos + size])
        self._read_pos += size
        return data

    def read_varint(self):
        value = 0
        shift = 0
        while True:
            if not self._ensure(1):
                return None
            byte = self._buf[self._read_pos]
            self._read_pos += 1
            value |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                return value
            shift += 7
            if shift > 70:
                raise ValueError('invalid canonical frame varint')


def iter_archive_records(blob):
    """Yield ``(generation, label_bytes, count, retired_bool)`` in gen order."""
    reader = _CanonicalReader(blob)
    if reader.read_exact(len(ARCHIVE_CANONICAL_MAGIC)) != ARCHIVE_CANONICAL_MAGIC:
        raise ValueError('invalid archive frame blob magic')
    overflow_bytes = reader.read_exact(8)
    if not overflow_bytes or len(overflow_bytes) != 8:
        raise ValueError('truncated archive frame header')
    while True:
        generation = reader.read_varint()
        if generation is None:
            return
        label_len = reader.read_varint()
        label = reader.read_exact(label_len) if label_len is not None else None
        count = reader.read_varint()
        state_byte = reader.read_exact(1)
        if label_len is None or label is None or count is None or state_byte is None:
            raise ValueError('truncated archive frame record')
        yield generation, label, count, state_byte[0] == 1


def _validate_adjacent_boundary(old_blob, new_blob):
    """Check the generation continuity rules for one eligible adjacent pair.

    The pair is only considered when the two frame ids are exactly consecutive
    (caller decides).  ``old_blob`` is the earlier-tick frame.  Both canonical
    streams are generation-ordered, so the check is a streaming merge and never
    materializes either frame's row set.
    """
    old_iter = iter_archive_records(old_blob)
    new_iter = iter_archive_records(new_blob)
    try:
        old = next(old_iter)
    except StopIteration:
        return
    new = next(new_iter, None)
    while True:
        old_gen, old_label, old_count, old_retired = old
        while new is not None and new[0] < old_gen:
            new = next(new_iter, None)
        if new is None or new[0] > old_gen:
            # The old generation has no counterpart in the later frame.
            if not old_retired:
                raise ArchiveError(
                    'frame_conflict',
                    'active generation %d of the earlier frame is missing '
                    'from the next frame' % old_gen)
            # A retired generation simply disappears from later frames.
        else:
            new_gen, new_label, new_count, _new_retired = new
            if new_label != old_label:
                raise ArchiveError(
                    'frame_conflict',
                    'generation %d is bound to different labels across '
                    'adjacent frames' % old_gen)
            if old_retired:
                raise ArchiveError(
                    'frame_conflict',
                    'retired generation %d reappears in a later frame' % old_gen)
            if new_count < old_count:
                raise ArchiveError(
                    'frame_conflict',
                    'count regressed for generation %d (%d -> %d)'
                    % (old_gen, old_count, new_count))
            new = next(new_iter, None)
        try:
            old = next(old_iter)
        except StopIteration:
            return


class MetricArchive:
    """SQLite archive of paged Counter frames keyed by ``(source, tick)``.

    Construct with the fixed operator roster ``sources`` (1..8 distinct names
    of 1..32 UTF-8 bytes each).  Reopening the same file requires the same
    source set; tuple order may differ.
    """

    def __init__(self, path, *, sources):
        if isinstance(sources, (str, bytes)) or \
                not isinstance(sources, (tuple, list)):
            raise ValueError('sources must be a tuple of 1..8 distinct names')
        names = tuple(sources)
        if not ARCHIVE_SOURCE_MIN <= len(names) <= ARCHIVE_SOURCE_MAX:
            raise ValueError('sources must contain %d..%d distinct names'
                             % (ARCHIVE_SOURCE_MIN, ARCHIVE_SOURCE_MAX))
        seen = set()
        for name in names:
            _check_archive_source_name(name)
            if name in seen:
                raise ValueError('source names must be distinct: %r' % (name,))
            seen.add(name)
        if not isinstance(path, (str, os.PathLike)):
            raise ValueError('path must be a filesystem path')
        self.path = os.path.realpath(os.fspath(path))
        self._sources = names
        self._source_set = set(names)

        with closing(sqlite3.connect(self.path, timeout=30)) as conn:
            conn.execute('PRAGMA busy_timeout=30000')
            conn.execute('BEGIN IMMEDIATE')
            conn.execute(
                'CREATE TABLE IF NOT EXISTS archive_meta ('
                'id INTEGER PRIMARY KEY CHECK(id=1), '
                'latest_tick INTEGER)')
            conn.execute(
                'CREATE TABLE IF NOT EXISTS archive_sources ('
                'name TEXT PRIMARY KEY, '
                'max_evicted_fid INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID')
            conn.execute(
                'CREATE TABLE IF NOT EXISTS archive_frames ('
                'source TEXT NOT NULL, '
                'tick INTEGER NOT NULL, '
                'frame_id INTEGER NOT NULL, '
                'overflow INTEGER NOT NULL, '
                'fingerprint TEXT NOT NULL, '
                'active_rows INTEGER NOT NULL, '
                'retired_rows INTEGER NOT NULL, '
                'blob BLOB NOT NULL, '
                'PRIMARY KEY (source, tick)) WITHOUT ROWID')
            # Covering index for the tick-range metadata scans used by check;
            # the large blob column stays in the PK table.
            conn.execute(
                'CREATE INDEX IF NOT EXISTS archive_frames_tick '
                'ON archive_frames (tick, source, frame_id)')

            stored = {row[0] for row in
                      conn.execute('SELECT name FROM archive_sources')}
            if not stored:
                conn.executemany(
                    'INSERT INTO archive_sources (name, max_evicted_fid) '
                    'VALUES (?, 0)', [(name,) for name in names])
                conn.execute(
                    'INSERT INTO archive_meta (id, latest_tick) VALUES (1, NULL)')
            elif stored != self._source_set or len(stored) != len(names):
                # Close without commit: the schema creation is harmless but the
                # configuration mismatch must leave the persisted roster.
                raise ValueError(
                    'source set %r differs from the persisted archive '
                    'configuration %r' % (sorted(names), sorted(stored)))
            conn.commit()

    # ------------------------------------------------------------- retention

    def advance(self, latest_tick):
        """Advance the committed retention frontier to ``latest_tick``.

        The usable coordinate window afterwards is
        ``[max(1, latest_tick - 63), latest_tick]``.  Repeating the same tick
        is idempotent; moving backwards raises ``ValueError``.  Frames and
        their evidence below the new lower bound are deleted in one
        transaction and can never be read back or refilled from old frames.
        Returns the committed ``(lower, latest)`` window.
        """
        _check_positive_int64(latest_tick, 'latest_tick')
        conn = sqlite3.connect(self.path, timeout=30)
        try:
            conn.execute('PRAGMA busy_timeout=30000')
            conn.execute('BEGIN IMMEDIATE')
            current = conn.execute(
                'SELECT latest_tick FROM archive_meta WHERE id=1').fetchone()[0]
            if current is not None and latest_tick < current:
                raise ValueError(
                    'advance tick %d is behind the committed frontier %d'
                    % (latest_tick, current))
            lower = max(1, latest_tick - (ARCHIVE_RETENTION_TICKS - 1))
            conn.execute('UPDATE archive_meta SET latest_tick=? WHERE id=1',
                         (latest_tick,))
            # Remember the highest frame id removed per source so a later
            # in-window feed cannot reuse or precede an evicted frame id.
            evicted = conn.execute(
                'SELECT source, MAX(frame_id) FROM archive_frames '
                'WHERE tick < ? GROUP BY source', (lower,)).fetchall()
            for source, max_frame_id in evicted:
                conn.execute(
                    'DELETE FROM archive_frames WHERE source=? AND tick < ?',
                    (source, lower))
                conn.execute(
                    'UPDATE archive_sources SET max_evicted_fid='
                    'MAX(max_evicted_fid, ?) WHERE name=?',
                    (max_frame_id, source))
            conn.commit()
            return (lower, latest_tick)
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _window_lower(self, latest):
        if latest is None:
            return None
        return max(1, latest - (ARCHIVE_RETENTION_TICKS - 1))

    # ---------------------------------------------------------------- ingest

    def ingest(self, source, tick, frame_id, overflow, pages):
        """Import one complete frozen frame for ``source`` at logical ``tick``.

        Returns ``True`` for a newly committed position and ``False`` when the
        exact same frame (frame id, overflow and all row content, independent
        of paging) is replayed.  Raises ``ArchiveError`` with
        ``reason='incomplete_frame'`` / ``'frame_conflict'`` /
        ``'expired'`` / ``'future'`` and ``ValueError`` for bad parameters or
        page structure.  Exceptions raised by the ``pages`` iterator propagate
        unchanged and leave no committed evidence.
        """
        if source not in self._source_set:
            raise ValueError('unknown archive source: %r' % (source,))
        _check_positive_int64(tick, 'tick')
        _check_positive_int64(frame_id, 'frame_id')
        if type(overflow) is not int or isinstance(overflow, bool) \
                or overflow < 0 or overflow > MAX_COUNT:
            raise ValueError(
                'overflow must be a nonnegative signed 64-bit integer')

        conn = sqlite3.connect(self.path, timeout=30)
        try:
            conn.execute('PRAGMA busy_timeout=30000')
            conn.execute('BEGIN IMMEDIATE')

            latest = conn.execute(
                'SELECT latest_tick FROM archive_meta WHERE id=1').fetchone()[0]
            lower = self._window_lower(latest)
            # Range rejection happens before a single page is consumed.
            if lower is not None and tick < lower:
                raise ArchiveError(
                    'expired',
                    'tick %d is below the retained lower bound %d'
                    % (tick, lower))
            if latest is not None and tick > latest:
                raise ArchiveError(
                    'future',
                    'tick %d is beyond the advanced frontier %d'
                    % (tick, latest))

            evicted_fid = conn.execute(
                'SELECT max_evicted_fid FROM archive_sources WHERE name=?',
                (source,)).fetchone()[0]
            if frame_id <= evicted_fid:
                raise ArchiveError(
                    'frame_conflict',
                    'frame id %d reuses or precedes the evicted frame id '
                    'high-water mark %d for source %r'
                    % (frame_id, evicted_fid, source))

            existing = conn.execute(
                'SELECT frame_id, fingerprint FROM archive_frames '
                'WHERE source=? AND tick=?', (source, tick)).fetchone()
            predecessor = conn.execute(
                'SELECT tick, frame_id FROM archive_frames '
                'WHERE source=? AND tick < ? ORDER BY tick DESC LIMIT 1',
                (source, tick)).fetchone()
            successor = conn.execute(
                'SELECT tick, frame_id FROM archive_frames '
                'WHERE source=? AND tick > ? ORDER BY tick ASC LIMIT 1',
                (source, tick)).fetchone()

            # Frame ids must grow strictly with logical coordinates.
            if predecessor is not None and frame_id <= predecessor[1]:
                raise ArchiveError(
                    'frame_conflict',
                    'frame id %d at tick %d is not after predecessor frame '
                    'id %d at tick %d'
                    % (frame_id, tick, predecessor[1], predecessor[0]))
            if successor is not None and frame_id >= successor[1]:
                raise ArchiveError(
                    'frame_conflict',
                    'frame id %d at tick %d is not before successor frame '
                    'id %d at tick %d'
                    % (frame_id, tick, successor[1], successor[0]))

            # ---- consume and validate the page stream -------------------
            try:
                page_iter = iter(pages)
            except TypeError as exc:
                raise ValueError(
                    'pages must be an iterable of (rows, next_after) pairs'
                ) from exc

            hasher = hashlib.sha256()
            compressor = zlib.compressobj(9, zlib.DEFLATED, zlib.MAX_WBITS)
            prefix = ARCHIVE_CANONICAL_MAGIC + struct.pack('>q', overflow)
            hasher.update(prefix)
            compressed = bytearray()
            compressed.extend(compressor.compress(prefix))

            total_rows = 0
            active_rows = 0
            retired_rows = 0
            previous_generation = 0
            page_index = 0

            while True:
                try:
                    page_item = next(page_iter)
                except StopIteration:
                    if page_index == 0:
                        raise ArchiveError(
                            'incomplete_frame', 'no page was delivered')
                    raise ArchiveError(
                        'incomplete_frame',
                        'page stream ended after a non-final page')
                page_index += 1

                if not isinstance(page_item, (tuple, list)) \
                        or len(page_item) != 2:
                    raise ValueError(
                        'each page must be a (rows, next_after) pair')
                page_rows, cursor = page_item
                if cursor is not None:
                    _check_positive_int64(cursor, 'next_after')

                try:
                    row_iter = iter(page_rows)
                except TypeError as exc:
                    raise ValueError('page rows must be an iterable') from exc

                page_row_count = 0
                page_last_generation = None
                for row in row_iter:
                    try:
                        generation, label, count, state = row
                    except (TypeError, ValueError) as exc:
                        raise ValueError(
                            'each row must be a (generation, label, count, '
                            'state) tuple') from exc
                    _check_positive_int64(generation, 'generation')
                    _check_label(label)
                    if type(count) is not int or isinstance(count, bool) \
                            or count < 0 or count > MAX_COUNT:
                        raise ValueError(
                            'row count must be a nonnegative signed 64-bit '
                            'integer')
                    if state not in ('active', 'retired'):
                        raise ValueError(
                            'row state must be %r or %r'
                            % ('active', 'retired'))
                    if generation <= previous_generation:
                        raise ValueError(
                            'row generations must be positive and strictly '
                            'increasing across pages')
                    label_bytes = label.encode('utf-8')
                    record = _encode_archive_record(
                        generation, label_bytes, count,
                        state == 'retired')
                    hasher.update(record)
                    compressed.extend(compressor.compress(record))
                    previous_generation = generation
                    page_last_generation = generation
                    page_row_count += 1
                    total_rows += 1
                    if state == 'active':
                        active_rows += 1
                        if active_rows > ARCHIVE_MAX_ACTIVE_ROWS:
                            raise ValueError(
                                'a frame may contain at most %d active rows'
                                % ARCHIVE_MAX_ACTIVE_ROWS)
                    else:
                        retired_rows += 1
                        if retired_rows > ARCHIVE_MAX_RETIRED_ROWS:
                            raise ValueError(
                                'a frame may contain at most %d retired rows'
                                % ARCHIVE_MAX_RETIRED_ROWS)

                if page_row_count > ARCHIVE_PAGE_MAX_ROWS:
                    raise ValueError(
                        'a page may contain at most %d rows'
                        % ARCHIVE_PAGE_MAX_ROWS)

                if cursor is not None:
                    # A non-final page must be non-empty and its cursor is
                    # exactly its last row generation.
                    if page_row_count == 0:
                        raise ValueError(
                            'a non-final page with a next_after cursor must '
                            'be non-empty')
                    if cursor != page_last_generation:
                        raise ValueError(
                            'next_after must equal the generation of the '
                            'last row on its page')
                    # The next loop iteration either yields the final page or
                    # exhausts the stream -> incomplete_frame.
                    continue

                # cursor is None: this is declared the final page.
                if page_row_count == 0 and total_rows != 0:
                    raise ValueError(
                        'an empty final page is only legal for an empty '
                        'frame consisting of that single empty page')
                try:
                    extra = next(page_iter)
                except StopIteration:
                    break
                raise ValueError(
                    'unexpected additional page after the cursor-None final '
                    'page: %r' % (extra,))

            compressed.extend(compressor.flush())
            frame_blob = bytes(compressed)
            fingerprint = hasher.hexdigest()

            if existing is not None:
                if existing[0] == frame_id and existing[1] == fingerprint:
                    # Identical position and identical identity: idempotent
                    # replay, including a different page grouping.
                    conn.commit()
                    return False
                raise ArchiveError(
                    'frame_conflict',
                    'position (source=%r, tick=%d) already holds a frame with '
                    'a different frame id or content' % (source, tick))

            conn.execute(
                'INSERT INTO archive_frames (source, tick, frame_id, '
                'overflow, fingerprint, active_rows, retired_rows, blob) '
                'VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                (source, tick, frame_id, overflow, fingerprint,
                 active_rows, retired_rows, frame_blob))

            # Both eligible adjacent boundaries must satisfy the generation
            # continuity rules.  A boundary is eligible exactly when the two
            # coordinates are consecutive integers AND the two frame ids are
            # exactly consecutive; a missing coordinate or a physical frame-id
            # gap means the interval is simply unknown and imposes no content
            # chain.
            if predecessor is not None \
                    and tick - predecessor[0] == 1 \
                    and frame_id == predecessor[1] + 1:
                prev_blob = conn.execute(
                    'SELECT blob FROM archive_frames WHERE source=? AND tick=?',
                    (source, predecessor[0])).fetchone()[0]
                _validate_adjacent_boundary(prev_blob, frame_blob)
            if successor is not None \
                    and successor[0] - tick == 1 \
                    and successor[1] == frame_id + 1:
                succ_blob = conn.execute(
                    'SELECT blob FROM archive_frames WHERE source=? AND tick=?',
                    (source, successor[0])).fetchone()[0]
                _validate_adjacent_boundary(frame_blob, succ_blob)

            conn.commit()
            return True
        except BaseException:
            # Covers validation failures, ArchiveError/ValueError and even a
            # user iterator raising: the transaction (including the staged
            # insert) is rolled back before the exception propagates.
            conn.rollback()
            raise
        finally:
            conn.close()

    # ---------------------------------------------------------------- check

    def _extract_label_rows(self, blob, label_bytes):
        """Return the requested label's ``(generation, count, retired)`` rows."""
        return tuple(
            (generation, count, retired)
            for generation, row_label, count, retired
            in iter_archive_records(blob)
            if row_label == label_bytes)

    def check(self, label, start, end, *, threshold, consecutive):
        """Judge consecutive sampling intervals for one label.

        Returns ``(status, intervals)`` where ``status`` is one of
        ``'breach'`` / ``'clear'`` / ``'unknown'`` and ``intervals`` is the
        tuple of ``(tick, known, missing)`` for ending ticks
        ``start + 1 .. end``.  All reads happen in one read transaction so a
        concurrent commit/advance cannot split one query across states.
        """
        _check_label(label)
        _check_positive_int64(start, 'start')
        _check_positive_int64(end, 'end')
        if start >= end:
            raise ValueError('start must be strictly smaller than end')
        if type(threshold) is not int or isinstance(threshold, bool) \
                or not 1 <= threshold <= (1 << 127) - 1:
            raise ValueError(
                'threshold must be an integer in 1..2**127 - 1')
        interval_count = end - start
        if type(consecutive) is not int or isinstance(consecutive, bool) \
                or not 1 <= consecutive <= interval_count:
            raise ValueError(
                'consecutive must be an integer in 1..%d' % interval_count)
        label_bytes = label.encode('utf-8')

        conn = sqlite3.connect(self.path, timeout=30)
        try:
            conn.execute('PRAGMA busy_timeout=30000')
            conn.execute('BEGIN')
            latest = conn.execute(
                'SELECT latest_tick FROM archive_meta WHERE id=1').fetchone()[0]
            lower = self._window_lower(latest)
            # Both reasons may apply; expired has priority.
            if lower is not None and start < lower:
                raise ArchiveError(
                    'expired',
                    'query start %d is below the retained lower bound %d'
                    % (start, lower))
            if latest is not None and end > latest:
                raise ArchiveError(
                    'future',
                    'query end %d is beyond the advanced frontier %d'
                    % (end, latest))

            frame_meta = {
                (source, tick): frame_id
                for source, tick, frame_id in conn.execute(
                    'SELECT source, tick, frame_id FROM archive_frames '
                    'WHERE tick BETWEEN ? AND ?', (start, end))
            }

            label_cache = {}

            def label_rows(source, tick):
                key = (source, tick)
                rows = label_cache.get(key)
                if rows is None:
                    row = conn.execute(
                        'SELECT blob FROM archive_frames '
                        'WHERE source=? AND tick=?', key).fetchone()
                    if row is None:
                        rows = ()
                    else:
                        rows = self._extract_label_rows(row[0], label_bytes)
                    label_cache[key] = rows
                return rows

            intervals = []
            for tick in range(start + 1, end + 1):
                known = 0
                missing = []
                for source in self._sources:
                    previous_id = frame_meta.get((source, tick - 1))
                    current_id = frame_meta.get((source, tick))
                    if previous_id is None or current_id is None \
                            or current_id != previous_id + 1:
                        # Both points must exist and the physical frame ids
                        # must be exactly adjacent for this source to contribute.
                        missing.append(source)
                        continue

                    rows_previous = label_rows(source, tick - 1)
                    rows_current = label_rows(source, tick)
                    current_by_generation = {
                        generation: (count, retired)
                        for generation, count, retired in rows_current}
                    previous_generations = {
                        generation for generation, _count, _retired
                        in rows_previous}

                    # Active generations of the earlier frame contribute the
                    # later value (active count or retired ending value) minus
                    # the earlier frozen count; counts never regress for a
                    # paired boundary.
                    for generation, previous_count, previous_retired \
                            in rows_previous:
                        if not previous_retired:
                            current_count, _current_retired = \
                                current_by_generation[generation]
                            known += current_count - previous_count

                    # Generations newly present in the later frame contribute
                    # their full value -- including a generation admitted and
                    # retired inside this same interval.  Generations already
                    # retired in the earlier frame contribute nothing.
                    for generation, current_count, _retired in rows_current:
                        if generation not in previous_generations:
                            known += current_count

                missing.sort(key=lambda name: name.encode('utf-8'))
                intervals.append((tick, known, tuple(missing)))
            conn.rollback()
        finally:
            conn.close()

        classifications = []
        for _tick, known, missing in intervals:
            if known >= threshold:
                classifications.append('reach')
            elif not missing:
                classifications.append('below')
            else:
                classifications.append('unknown')

        breach = False
        every_window_has_below = True
        window_count = len(classifications) - consecutive + 1
        for window_start in range(window_count):
            window = classifications[window_start:window_start + consecutive]
            if all(kind == 'reach' for kind in window):
                breach = True
            if not any(kind == 'below' for kind in window):
                every_window_has_below = False

        if breach:
            status = 'breach'
        elif every_window_has_below:
            status = 'clear'
        else:
            status = 'unknown'
        return status, tuple(intervals)


# ===========================================================================
# Two-shard routed namespace migration (RoutedCounter).
# ===========================================================================
#
# A RoutedCounter owns one small routing SQLite file and binds exactly two
# already-open Counter ledgers (shard names 1..32 UTF-8 bytes).  The routing
# database is the authoritative plane: the committed namespace->shard routes,
# the single in-flight move and its fixed member batch all live there.  The
# shard ledgers additionally carry the target-side preview rows, the whole-batch
# slot reservation and the idempotent cut markers, so a target preview can be
# served from the target file alone and a finish/cancel saga survives process
# exits and retries.
#
# Serialization: every mutating router call and every router.observe takes a
# short BEGIN IMMEDIATE transaction on the routing file for its whole
# decision (shard writes are separate short transactions, always acquired in
# router-first lock order).  A finish therefore cannot interleave an
# observation between its source cut and its route publish; a killed process
# releases every SQLite lock and the persisted markers let the same call resume.

class RoutedCounter:
    """Route ``namespace/suffix`` labels across two named Counter shards.

    Construction validates the parameters and, on first registration, that
    every existing active label on both ledgers already belongs to a managed
    namespace whose initial route points at that shard.  Reopening the same
    routing file with the same two ledgers and initial configuration (dict
    order may differ) reconciles the persistent identity bindings and keeps
    using the committed routes -- it never reinitializes.
    """

    def __init__(self, path, *, shards, routes):
        if not isinstance(path, (str, os.PathLike)):
            raise ValueError('path must be a filesystem path')
        self.path = os.path.realpath(os.fspath(path))

        if not isinstance(shards, dict) or len(shards) != ROUTER_SHARD_COUNT:
            raise ValueError('shards must be a dict with exactly two named '
                             'Counter instances')
        shard_items = []
        seen_files = set()
        for name, counter in shards.items():
            _check_shard_name(name)
            if not isinstance(counter, Counter):
                raise ValueError('shard %r must be an open Counter' % name)
            if not _strict_int(counter.limit) or \
                    not 0 <= counter.limit <= HANDOFF_LIMIT_MAX:
                raise ValueError('shard %r quota must be an integer in '
                                 '0..%d' % (name, HANDOFF_LIMIT_MAX))
            real_path = os.path.realpath(counter.path)
            if real_path == self.path:
                raise ValueError('the routing database must be a different '
                                 'ordinary file from both shard ledgers')
            if real_path in seen_files:
                raise ValueError('the two shards must be distinct database files')
            seen_files.add(real_path)
            shard_items.append((name, counter, real_path))

        if isinstance(routes, (str, bytes)) or \
                not isinstance(routes, dict) or \
                not ROUTER_ROUTES_MIN <= len(routes) <= ROUTER_ROUTES_MAX:
            raise ValueError('routes must be a dict with 1..%d namespaces'
                             % ROUTER_ROUTES_MAX)
        shard_names = {name for name, _counter, _path in shard_items}
        initial_routes = {}
        for namespace, owner in routes.items():
            _check_namespace(namespace)
            if not isinstance(owner, str) or owner not in shard_names:
                raise ValueError(
                    'route for namespace %r must name one of the shards %s'
                    % (namespace, sorted(shard_names)))
            initial_routes[namespace] = owner

        self._shard_items = tuple(shard_items)
        self.shards = {name: counter for name, counter, _path in shard_items}
        self._shard_paths = {name: real_path
                             for name, _counter, real_path in shard_items}
        self._initial_routes = dict(initial_routes)
        self.router_identity = None

        with self._rdb(write=True) as rdb:
            self._create_schema(rdb)
            config = rdb.execute(
                'SELECT router_identity FROM router_config WHERE id=1'
            ).fetchone()
            if config is None:
                self.router_identity = uuid.uuid4().hex
                # Validate the existing ledgers against the INITIAL assignment
                # before the routing configuration is committed.  The shard
                # write transaction also proves both ledgers are writable.
                self._validate_initial_conformance()
                rdb.execute(
                    'INSERT INTO router_config (id, router_identity) '
                    'VALUES (1, ?)', (self.router_identity,))
                for namespace, owner in self._initial_routes.items():
                    rdb.execute(
                        'INSERT INTO router_routes (namespace, shard_name) '
                        'VALUES (?, ?)', (namespace, owner))
                for name, counter, real_path in self._shard_items:
                    identity = self._read_ledger_identity(counter)
                    rdb.execute(
                        'INSERT INTO router_shards '
                        '(name, target_identity, target_path, shard_limit) '
                        'VALUES (?, ?, ?, ?)',
                        (name, identity, real_path, counter.limit))
            else:
                self.router_identity = config[0]
                self._reopen_reconcile(rdb)

        # Bind (or re-assert) the exclusivity marker in each ledger.  The
        # conflict check and insert run inside the ledger's own write
        # transaction, so concurrent routers serialize on the shard lock.
        self._bind_shards()
        # Drop shard-side rows belonging to moves the router no longer knows
        # about (crashed terminal cleanup); keep every current move's preview
        # and reservation intact for resume.
        self._reconcile_orphan_shard_rows()

    @contextmanager
    def _rdb(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=30)) as conn, conn:
            conn.execute('PRAGMA busy_timeout=30000')
            conn.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield conn

    @staticmethod
    def _create_schema(rdb):
        rdb.execute('CREATE TABLE IF NOT EXISTS router_config ('
                    'id INTEGER PRIMARY KEY CHECK(id=1), '
                    'router_identity TEXT NOT NULL)')
        rdb.execute('CREATE TABLE IF NOT EXISTS router_meta ('
                    'key TEXT PRIMARY KEY, value INTEGER NOT NULL) WITHOUT ROWID')
        rdb.execute('CREATE TABLE IF NOT EXISTS router_routes ('
                    'namespace TEXT PRIMARY KEY, '
                    'shard_name TEXT NOT NULL) WITHOUT ROWID')
        rdb.execute('CREATE TABLE IF NOT EXISTS router_shards ('
                    'name TEXT PRIMARY KEY, '
                    'target_identity TEXT NOT NULL, '
                    'target_path TEXT NOT NULL, '
                    'shard_limit INTEGER NOT NULL) WITHOUT ROWID')
        rdb.execute('CREATE TABLE IF NOT EXISTS router_moves ('
                    'move_id INTEGER PRIMARY KEY, '
                    'namespace TEXT NOT NULL, '
                    'source TEXT NOT NULL, '
                    'destination TEXT NOT NULL, '
                    "phase TEXT NOT NULL CHECK(phase IN "
                    "('preparing', 'cancelling')), "
                    'total INTEGER NOT NULL)')
        rdb.execute('CREATE TABLE IF NOT EXISTS router_move_members ('
                    'move_id INTEGER NOT NULL, '
                    'label TEXT NOT NULL, '
                    'ord INTEGER NOT NULL, '
                    'source_generation INTEGER NOT NULL, '
                    'source_identity TEXT NOT NULL, '
                    'prepared INTEGER NOT NULL DEFAULT 0, '
                    'PRIMARY KEY (move_id, label)) WITHOUT ROWID')
        rdb.execute("INSERT OR IGNORE INTO router_meta(key, value) "
                    "VALUES ('move_seq', 0)")

    @staticmethod
    def _read_ledger_identity(counter):
        with counter._db() as db:
            return counter._identity_value(db)

    def _validate_initial_conformance(self):
        """Every active label must be managed and routed to this shard."""
        for name, counter, _real_path in self._shard_items:
            # A write transaction is the explicit "both ledgers writable"
            # check required at first registration; it only reads here.
            with counter._db(write=True) as sdb:
                labels = [row[0] for row in
                          sdb.execute('SELECT label FROM counters')]
            for label in labels:
                try:
                    namespace, _suffix = _split_managed_label(label)
                except ValueError as exc:
                    raise ValueError(
                        'existing active label %r on shard %r does not fit '
                        'the namespace/suffix rule: %s'
                        % (label, name, exc)) from exc
                owner = self._initial_routes.get(namespace)
                if owner is None:
                    raise ValueError(
                        'existing active label %r on shard %r uses namespace '
                        '%r absent from the initial routes'
                        % (label, name, namespace))
                if owner != name:
                    raise ValueError(
                        'existing active label %r belongs to namespace %r, '
                        'whose initial route points at shard %r, not %r'
                        % (label, namespace, owner, name))

    def _reopen_reconcile(self, rdb):
        stored_routes = dict(rdb.execute(
            'SELECT namespace, shard_name FROM router_routes'))
        stored_shards = {
            row[0]: (row[1], row[2], row[3])
            for row in rdb.execute(
                'SELECT name, target_identity, target_path, shard_limit '
                'FROM router_shards')
        }
        provided_names = {name for name, _c, _p in self._shard_items}
        if set(stored_shards) != provided_names:
            raise ValueError(
                'shard name set %r differs from the persisted routing '
                'configuration %r'
                % (sorted(provided_names), sorted(stored_shards)))
        if set(stored_routes) != set(self._initial_routes):
            raise ValueError(
                'route namespace set %r differs from the persisted '
                'configuration %r'
                % (sorted(self._initial_routes), sorted(stored_routes)))
        for name, counter, _real_path in self._shard_items:
            bound_identity, _bound_path, bound_limit = stored_shards[name]
            actual_identity = self._read_ledger_identity(counter)
            if actual_identity != bound_identity:
                # The same shard name now opens a different physical ledger:
                # the named binding was replaced.
                raise MoveError(
                    'shard_conflict',
                    'shard %r is bound to ledger identity %s but the opened '
                    'Counter reports %s'
                    % (name, bound_identity, actual_identity))
            if counter.limit != bound_limit:
                raise ValueError(
                    'shard %r quota %d differs from the persisted binding %d'
                    % (name, counter.limit, bound_limit))
        # Note: the persisted route ASSIGNMENTS are authoritative even when
        # the caller passes the original initial map after a completed move.

    def _bind_shards(self):
        for name, counter, _real_path in self._shard_items:
            with counter._db(write=True) as sdb:
                sdb.execute(
                    'CREATE TABLE IF NOT EXISTS router_bindings ('
                    'router_id TEXT PRIMARY KEY, '
                    'router_path TEXT NOT NULL, '
                    'shard_name TEXT NOT NULL) WITHOUT ROWID')
                rows = sdb.execute(
                    'SELECT router_id FROM router_bindings').fetchall()
                for (other_id,) in rows:
                    if other_id != self.router_identity:
                        raise MoveError(
                            'shard_conflict',
                            'ledger %r already joins another routing set '
                            '(router identity %s)' % (counter.path, other_id))
                sdb.execute(
                    'INSERT OR REPLACE INTO router_bindings '
                    '(router_id, router_path, shard_name) VALUES (?, ?, ?)',
                    (self.router_identity, self.path, name))

    def _reconcile_orphan_shard_rows(self):
        with self._rdb() as rdb:
            active_ids = [row[0] for row in
                          rdb.execute('SELECT move_id FROM router_moves')]
        for counter in self.shards.values():
            with counter._db(write=True) as sdb:
                if active_ids:
                    marks = ','.join('?' * len(active_ids))
                    params = tuple(active_ids)
                    sdb.execute(
                        'DELETE FROM move_previews WHERE move_id NOT IN (%s)'
                        % marks, params)
                    sdb.execute(
                        'DELETE FROM move_slot_holds WHERE hold_id NOT IN (%s)'
                        % marks, params)
                    sdb.execute(
                        'DELETE FROM router_move_cuts WHERE move_id NOT IN (%s)'
                        % marks, params)
                else:
                    sdb.execute('DELETE FROM move_previews')
                    sdb.execute('DELETE FROM move_slot_holds')
                    sdb.execute('DELETE FROM router_move_cuts')

    def _current_move(self, rdb, move_id=None):
        if move_id is None:
            return rdb.execute(
                'SELECT move_id, namespace, source, destination, phase, total '
                'FROM router_moves LIMIT 1').fetchone()
        return rdb.execute(
            'SELECT move_id, namespace, source, destination, phase, total '
            'FROM router_moves WHERE move_id=?', (move_id,)).fetchone()

    @staticmethod
    def _status_tuple(rdb, move_id, phase, total):
        ready = rdb.execute(
            'SELECT COUNT(*) FROM router_move_members '
            'WHERE move_id=? AND prepared=1', (move_id,)).fetchone()[0]
        return move_id, phase, ready, total

    def _next_move_id(self, rdb):
        current = rdb.execute(
            "SELECT value FROM router_meta WHERE key='move_seq'").fetchone()[0]
        move_id = current + 1
        if move_id > MAX_GENERATION:
            raise OverflowError('move sequence exhausted')
        rdb.execute('UPDATE router_meta SET value=? WHERE key=?',
                    (move_id, 'move_seq'))
        return move_id

    # ------------------------------------------------------------- read plane

    def owner(self, namespace):
        """Return the currently published shard name for ``namespace``."""
        _check_namespace(namespace)
        with self._rdb() as rdb:
            row = rdb.execute(
                'SELECT shard_name FROM router_routes WHERE namespace=?',
                (namespace,)).fetchone()
        if row is None:
            raise ValueError('namespace %r is not managed by this router'
                             % namespace)
        return row[0]

    def move_status(self):
        """Return ``None`` or ``(move_id, phase, ready, total)``."""
        with self._rdb() as rdb:
            move = self._current_move(rdb)
            if move is None:
                return None
            move_id, _ns, _src, _dst, phase, total = move
            return self._status_tuple(rdb, move_id, phase, total)

    def begin_scrape(self, shard, *, after_cut=None):
        """Open a Counter frame on ``shard`` through the router gate.

        Paused (``MoveError('move_in_progress')``) while a move is active;
        frames already opened directly or through this gate keep being read
        and acknowledged through their Counter handles.
        """
        if shard not in self.shards:
            raise ValueError('unknown shard: %r' % (shard,))
        with self._rdb() as rdb:
            move = self._current_move(rdb)
        if move is not None:
            raise MoveError('move_in_progress',
                           'a namespace move is in progress; scrape opening '
                           'is paused until it finishes or is cancelled')
        return self.shards[shard].begin_scrape(after_cut=after_cut)

    # -------------------------------------------------------------- observe

    def observe(self, label, increment=1):
        """Route one managed observation.

        Returns ``(published_shard, generation_or_none)``; the second item
        is the actual active generation that received the observation, or
        None when it wrote the shared overflow.  A count ceiling violation
        raises OverflowError and rolls the whole observation back -- counts,
        previews, preparations, generations and diagnostic weights are all
        untouched.
        """
        namespace, _suffix = _split_managed_label(label)
        if not _strict_int(increment) or not 1 <= increment <= MAX_COUNT:
            raise ValueError('invalid increment')

        # The router write lock serializes the routing decision (and thus the
        # cut window of finish_move) across threads and processes.
        with self._rdb(write=True) as rdb:
            routes = dict(rdb.execute(
                'SELECT namespace, shard_name FROM router_routes'))
            published = routes.get(namespace)
            if published is None:
                raise ValueError(
                    'namespace %r is not managed by this router' % namespace)

            move = self._current_move(rdb)
            target_name = published
            force_overflow = False
            preview_refresh = None  # (destination_shard, move_id, label)

            if move is not None and move[1] == namespace:
                move_id, _mns, source_name, destination_name, phase, _total = move
                # Until finish publishes the new route the moving namespace is
                # still externally served by its source shard and the original
                # generation.
                target_name = source_name
                member = rdb.execute(
                    'SELECT 1 FROM router_move_members '
                    'WHERE move_id=? AND label=?',
                    (move_id, label)).fetchone()
                if member is None:
                    # A label of the moving namespace that was not in the
                    # fixed batch can only enter the source overflow while
                    # the move is open.
                    force_overflow = True
                else:
                    preview_refresh = (destination_name, move_id, label)

            counter = self.shards[target_name]
            with counter._db(write=True) as sdb:
                admitted = counter._observe_in_tx(
                    sdb, label, increment, force_overflow=force_overflow)
                if admitted is None:
                    generation = None
                    new_count = None
                else:
                    generation, new_count = sdb.execute(
                        'SELECT generation, count FROM counters WHERE label=?',
                        (label,)).fetchone()

            # The source commit is public before the read-model preview is
            # refreshed; a rejected (overflowing) observation raised above and
            # never reaches this point, so previews never move backwards.
            if preview_refresh is not None and new_count is not None:
                destination_name, move_id, _label = preview_refresh
                with self.shards[destination_name]._db(write=True) as ddb:
                    ddb.execute(
                        'UPDATE move_previews SET count=? '
                        'WHERE move_id=? AND label=?',
                        (new_count, move_id, label))

            return target_name, generation

    # ------------------------------------------------------------- the move

    def begin_move(self, namespace, destination):
        """Fix the batch and reserve the destination slots; return move id.

        The batch is every active ``namespace/*`` label on the source at this
        instant, with its original generation and ledger identity, sorted by
        UTF-8 byte order (at most 256).  A rejected call changes nothing.
        """
        _check_namespace(namespace)
        if not isinstance(destination, str) or not destination:
            raise ValueError('destination must be a shard name')

        with self._rdb(write=True) as rdb:
            routes = dict(rdb.execute(
                'SELECT namespace, shard_name FROM router_routes'))
            source = routes.get(namespace)
            if source is None:
                raise ValueError('namespace %r is not managed by this router'
                                 % namespace)
            if destination not in self.shards:
                raise ValueError('destination shard %r is not one of the two '
                                 'bound shards' % destination)
            if destination == source:
                raise ValueError('destination must differ from the current '
                                 'published shard %r' % source)
            if self._current_move(rdb) is not None:
                raise MoveError('move_in_progress',
                                'this router already has an active move')

            source_counter = self.shards[source]
            with source_counter._db() as sdb:
                source_identity = source_counter._identity_value(sdb)
                active_rows = sdb.execute(
                    'SELECT label, generation, count FROM counters').fetchall()

            prefix = namespace + MANAGED_LABEL_SEP
            members = [
                (label, generation, count)
                for label, generation, count in active_rows
                if label.startswith(prefix)
            ]
            members.sort(key=lambda item: item[0].encode('utf-8'))
            total = len(members)
            if total > MOVE_MAX_MEMBERS:
                raise MoveError(
                    'too_many_members',
                    'namespace %r has %d active labels; the batch limit is %d'
                    % (namespace, total, MOVE_MAX_MEMBERS))

            destination_counter = self.shards[destination]
            with destination_counter._db() as ddb:
                dest_limit = ddb.execute(
                    'SELECT series_limit FROM policy WHERE id=1').fetchone()[0]
                dest_active = ddb.execute(
                    'SELECT COUNT(*) FROM counters').fetchone()[0]
                dest_held = ddb.execute(
                    'SELECT COALESCE(SUM(reserved_slots), 0) '
                    'FROM move_slot_holds').fetchone()[0]
            free_slots = dest_limit - dest_active - dest_held
            if free_slots < total:
                raise MoveError(
                    'no_capacity',
                    'destination shard %r has %d free slot(s) but the whole '
                    'batch needs %d reserved slot(s) (limit=%d active=%d '
                    'held=%d)'
                    % (destination, max(0, free_slots), total, dest_limit,
                       dest_active, dest_held))

            move_id = self._next_move_id(rdb)
            rdb.execute(
                'INSERT INTO router_moves '
                '(move_id, namespace, source, destination, phase, total) '
                'VALUES (?, ?, ?, ?, ?, ?)',
                (move_id, namespace, source, destination,
                 MOVE_PHASE_PREPARING, total))
            for ordinal, (label, generation, _count) in enumerate(members):
                rdb.execute(
                    'INSERT INTO router_move_members '
                    '(move_id, label, ord, source_generation, '
                    'source_identity, prepared) VALUES (?, ?, ?, ?, ?, 0)',
                    (move_id, label, ordinal, generation, source_identity))

            # The reservation is persisted in the destination ledger itself
            # and commits before the router transaction publishes the move;
            # construction-time orphan reconciliation covers a crash between
            # the two commits.
            with destination_counter._db(write=True) as ddb:
                ddb.execute(
                    'INSERT INTO move_slot_holds (hold_id, reserved_slots) '
                    'VALUES (?, ?)', (move_id, total))
            return move_id

    def step_move(self, move_id, limit=32):
        """Prepare up to ``limit`` items (preparing) or undo them (cancelling).

        In ``'preparing'`` items are taken in UTF-8 byte order; each prepared
        item gets a live target preview row.  In ``'cancelling'`` prepared
        items are undone in reverse preparation order; the step that clears
        the last prepared item removes the preview/reservation/move state and
        returns ``None``.  Otherwise the fresh ``move_status()`` tuple is
        returned.
        """
        _check_positive_int64(move_id, 'move_id')
        if not _strict_int(limit) or \
                not MOVE_STEP_LIMIT_MIN <= limit <= MOVE_STEP_LIMIT_MAX:
            raise ValueError('limit must be an integer in %d..%d (booleans '
                             'are rejected)'
                             % (MOVE_STEP_LIMIT_MIN, MOVE_STEP_LIMIT_MAX))

        with self._rdb(write=True) as rdb:
            move = self._current_move(rdb, move_id)
            if move is None:
                raise MoveError('unknown_move',
                                'move id %d is not the current move' % move_id)
            move_id, namespace, source_name, destination_name, phase, total = move
            source = self.shards[source_name]
            destination = self.shards[destination_name]

            if phase == MOVE_PHASE_PREPARING:
                candidates = rdb.execute(
                    'SELECT label, ord FROM router_move_members '
                    'WHERE move_id=? AND prepared=0', (move_id,)).fetchall()
                candidates.sort(key=lambda row: row[1])
                for label, _ord in candidates[:limit]:
                    with source._db() as sdb:
                        row = sdb.execute(
                            'SELECT generation, count FROM counters '
                            'WHERE label=?', (label,)).fetchone()
                    if row is None:
                        # The fixed batch member must still be active on the
                        # source; managed writes never remove it pre-cut.
                        raise MoveError('not_ready',
                                        'selected label %r is no longer active '
                                        'on source shard %r'
                                        % (label, source_name))
                    source_generation, current_count = row
                    with destination._db(write=True) as ddb:
                        ddb.execute(
                            'INSERT INTO move_previews '
                            '(move_id, label, source_generation, count) '
                            'VALUES (?, ?, ?, ?) '
                            'ON CONFLICT(move_id, label) DO UPDATE SET '
                            'source_generation=excluded.source_generation, '
                            'count=excluded.count',
                            (move_id, label, source_generation, current_count))
                    rdb.execute(
                        'UPDATE router_move_members SET prepared=1 '
                        'WHERE move_id=? AND label=?', (move_id, label))
                return self._status_tuple(
                    rdb, move_id, MOVE_PHASE_PREPARING, total)

            # Cancelling: undo prepared items in reverse preparation order.
            prepared = rdb.execute(
                'SELECT label, ord FROM router_move_members '
                'WHERE move_id=? AND prepared=1', (move_id,)).fetchall()
            prepared.sort(key=lambda row: row[1], reverse=True)
            for label, _ord in prepared[:limit]:
                with destination._db(write=True) as ddb:
                    ddb.execute(
                        'DELETE FROM move_previews '
                        'WHERE move_id=? AND label=?', (move_id, label))
                rdb.execute(
                    'UPDATE router_move_members SET prepared=0 '
                    'WHERE move_id=? AND label=?', (move_id, label))

            remaining = rdb.execute(
                'SELECT COUNT(*) FROM router_move_members '
                'WHERE move_id=? AND prepared=1', (move_id,)).fetchone()[0]
            if remaining == 0:
                # Final cancel step: clear every preview, release the whole
                # destination reservation and drop all move metadata.  The
                # original route and source generations/counts are untouched.
                with destination._db(write=True) as ddb:
                    ddb.execute('DELETE FROM move_previews WHERE move_id=?',
                                (move_id,))
                    ddb.execute(
                        'DELETE FROM move_slot_holds WHERE hold_id=?',
                        (move_id,))
                    ddb.execute(
                        'DELETE FROM router_move_cuts WHERE move_id=?',
                        (move_id,))
                rdb.execute('DELETE FROM router_move_members WHERE move_id=?',
                            (move_id,))
                rdb.execute('DELETE FROM router_moves WHERE move_id=?',
                            (move_id,))
                return None

            return self._status_tuple(
                rdb, move_id, MOVE_PHASE_CANCELLING, total)

    def cancel_move(self, move_id):
        """Move the current move into ``'cancelling'`` (idempotent).

        Repeated calls keep the same progress; the actual item undo happens
        through ``step_move``.  Returns the fresh ``move_status()`` tuple.
        """
        _check_positive_int64(move_id, 'move_id')
        with self._rdb(write=True) as rdb:
            move = self._current_move(rdb, move_id)
            if move is None:
                raise MoveError('unknown_move',
                                'move id %d is not the current move' % move_id)
            _move_id, _ns, _src, _dst, phase, _total = move
            if phase == MOVE_PHASE_PREPARING:
                rdb.execute(
                    "UPDATE router_moves SET phase=? WHERE move_id=?",
                    (MOVE_PHASE_CANCELLING, move_id))
        return self.move_status()

    # --------------------------------------------------------------- finish

    def _check_finish_sequences(self, source, destination, total):
        with closing(sqlite3.connect(source.path, timeout=2)) as conn:
            conn.execute('PRAGMA busy_timeout=2000')
            source_frame_seq = conn.execute(
                "SELECT value FROM meta WHERE key='frame_seq'").fetchone()[0]
        with closing(sqlite3.connect(destination.path, timeout=2)) as conn:
            conn.execute('PRAGMA busy_timeout=2000')
            destination_frame_seq = conn.execute(
                "SELECT value FROM meta WHERE key='frame_seq'").fetchone()[0]
            destination_gen_seq = conn.execute(
                "SELECT value FROM meta WHERE key='gen_seq'").fetchone()[0]
        # Each shard must consume one frame id for the skipped breakpoint and
        # still be able to allocate the next real frame id afterwards.
        if source_frame_seq + 2 > MAX_GENERATION or \
                destination_frame_seq + 2 > MAX_GENERATION or \
                destination_gen_seq + total > MAX_GENERATION:
            raise MoveError(
                'sequence_exhausted',
                'not enough frame/generation ids remain for the cut '
                '(source frame_seq=%d, destination frame_seq=%d, '
                'destination gen_seq=%d, batch=%d)'
                % (source_frame_seq, destination_frame_seq,
                   destination_gen_seq, total))

    def _cut_source(self, source, move_id, labels):
        """Delete the batch from the source and skip one source frame id.

        Idempotent via ``router_move_cuts``: a retry after a crash reuses the
        captured count snapshot instead of touching the already-deleted rows.
        Returns ``{label: {'generation': g, 'count': c}}``.
        """
        with source._db(write=True) as sdb:
            marker = sdb.execute(
                'SELECT payload FROM router_move_cuts WHERE move_id=?',
                (move_id,)).fetchone()
            if marker is not None:
                return json.loads(marker[0])

            snapshot = {}
            for label in labels:
                row = sdb.execute(
                    'SELECT generation, count FROM counters WHERE label=?',
                    (label,)).fetchone()
                if row is None:
                    raise MoveError(
                        'not_ready',
                        'selected label %r is missing from the source ledger'
                        % label)
                snapshot[label] = {'generation': row[0], 'count': row[1]}

            # Consume one frame id without materializing a frame: the next
            # begin_scrape on this ledger allocates frame_seq+2, so the
            # physical frame pair straddling the move has a gap of one id.
            source._next_sequence(sdb, 'frame_seq')
            for label in labels:
                sdb.execute('DELETE FROM counters WHERE label=?', (label,))
            sdb.execute(
                'INSERT INTO router_move_cuts (move_id, stage, payload) '
                'VALUES (?, ?, ?)',
                (move_id, 'source_cut',
                 json.dumps(snapshot, ensure_ascii=False)))
            return snapshot

    def _cut_destination(self, destination, move_id, snapshot):
        """Insert the batch under fresh destination generations.

        Carries the full cumulative counts captured at the source cut; the
        destination generations are newly allocated from the destination
        library's monotonic sequence and never reuse source identities.  The
        reservation hold and preview rows are removed in the same
        transaction, and one destination frame id is skipped.  Idempotent
        via the destination cut marker.
        """
        with destination._db(write=True) as ddb:
            marker = ddb.execute(
                'SELECT 1 FROM router_move_cuts WHERE move_id=?',
                (move_id,)).fetchone()
            if marker is None:
                for label, info in snapshot.items():
                    new_generation = destination._next_sequence(
                        ddb, 'gen_seq')
                    ddb.execute(
                        'INSERT INTO counters (label, count, generation) '
                        'VALUES (?, ?, ?)',
                        (label, info['count'], new_generation))
                ddb.execute(
                    'DELETE FROM move_slot_holds WHERE hold_id=?', (move_id,))
                ddb.execute(
                    'DELETE FROM move_previews WHERE move_id=?', (move_id,))
                destination._next_sequence(ddb, 'frame_seq')
                ddb.execute(
                    'INSERT INTO router_move_cuts (move_id, stage, payload) '
                    'VALUES (?, ?, NULL)',
                    (move_id, 'destination_cut'))

    def _delete_cut_markers(self, move_id):
        for counter in self.shards.values():
            with counter._db(write=True) as db:
                db.execute(
                    'DELETE FROM router_move_cuts WHERE move_id=?', (move_id,))

    def finish_move(self, move_id):
        """Publish the route switch and perform the atomic three-ledger cut.

        Requires every member prepared and cancellation not started; otherwise
        ``MoveError('not_ready')``.  Sequence exhaustion raises
        ``MoveError('sequence_exhausted')`` before any mutation and leaves the
        move in flight and cancellable.  The cut is a crash-resumable saga:
        re-calling the same id after a process exit resumes from the durable
        shard cut markers without duplicating counts or generations.
        Returns the published destination shard name.
        """
        _check_positive_int64(move_id, 'move_id')
        with self._rdb(write=True) as rdb:
            move = self._current_move(rdb, move_id)
            if move is None:
                raise MoveError('unknown_move',
                                'move id %d is not the current move' % move_id)
            move_id, namespace, source_name, destination_name, phase, total = move
            if phase != MOVE_PHASE_PREPARING:
                raise MoveError('not_ready',
                                'move %d is already cancelling' % move_id)
            ready = rdb.execute(
                'SELECT COUNT(*) FROM router_move_members '
                'WHERE move_id=? AND prepared=1', (move_id,)).fetchone()[0]
            if ready != total:
                raise MoveError(
                    'not_ready',
                    'move %d has %d/%d labels prepared'
                    % (move_id, ready, total))

            member_rows = rdb.execute(
                'SELECT label FROM router_move_members '
                'WHERE move_id=? ORDER BY ord', (move_id,)).fetchall()
            labels = [row[0] for row in member_rows]
            source = self.shards[source_name]
            destination = self.shards[destination_name]

            # All sequence headroom checks happen before the first mutation.
            self._check_finish_sequences(source, destination, total)

            # Cut order: source capture+delete first (the counts are fixed in
            # the source marker), then destination insert under new gens, then
            # the single router transaction that publishes the route and drops
            # the move metadata.  The router write lock is held across the
            # whole saga, so no router.observe can slip a write between cuts.
            snapshot = self._cut_source(source, move_id, labels)
            self._cut_destination(destination, move_id, snapshot)

            rdb.execute(
                'UPDATE router_routes SET shard_name=? WHERE namespace=?',
                (destination_name, namespace))
            rdb.execute(
                'DELETE FROM router_move_members WHERE move_id=?', (move_id,))
            rdb.execute('DELETE FROM router_moves WHERE move_id=?', (move_id,))

        # The route switch is committed and the move no longer exists.  Remove
        # the now-redundant cut markers; a crash here is cleaned by
        # construction-time orphan reconciliation on the next reopen.
        self._delete_cut_markers(move_id)
        return destination_name
