"""Bound explicit metric series while retaining all measurement counts."""
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


MAX_COUNT = 2**63 - 1


@dataclass(frozen=True)
class Snapshot:
    series: tuple
    overflow: int

    @property
    def total(self):
        return self.overflow + sum(count for _, count in self.series)


class Counter:
    def __init__(self, path, limit):
        if type(limit) is not int or not 0 <= limit <= MAX_COUNT:
            raise ValueError('limit must be a nonnegative integer')
        self.path, self.limit = path, limit
        with self._db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS policy (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'series_limit INTEGER NOT NULL, overflow INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO policy VALUES (1,?,0)', (limit,))
            if db.execute('SELECT series_limit FROM policy').fetchone() != (limit,):
                raise ValueError('series limit differs from persisted policy')
            db.execute('CREATE TABLE IF NOT EXISTS counters (label TEXT PRIMARY KEY, count INTEGER NOT NULL)')

    @contextmanager
    def _db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    def observe(self, label, increment=1):
        """Return the series label, or None when the increment went to overflow."""
        if not isinstance(label, str) or not label or len(label.encode('utf-8')) > 128:
            raise ValueError('expected a nonempty label of at most 128 UTF-8 bytes')
        if type(increment) is not int or not 1 <= increment <= MAX_COUNT:
            raise ValueError('invalid increment')
        with self._db(write=True) as db:
            row = db.execute('SELECT count FROM counters WHERE label=?', (label,)).fetchone()
            if row is not None:
                db.execute('UPDATE counters SET count=? WHERE label=?', (self._add(row[0], increment), label))
            elif db.execute('SELECT COUNT(*) FROM counters').fetchone()[0] < self.limit:
                db.execute('INSERT INTO counters VALUES (?,?)', (label, increment))
            else:
                overflow = db.execute('SELECT overflow FROM policy').fetchone()[0]
                db.execute('UPDATE policy SET overflow=? WHERE id=1', (self._add(overflow, increment),))
                return None
            return label

    @staticmethod
    def _add(current, increment):
        total = current + increment
        if total > MAX_COUNT:
            raise OverflowError('metric count exceeds SQLite integer range')
        return total

    def snapshot(self):
        with self._db() as db:
            series = tuple(db.execute('SELECT label,count FROM counters ORDER BY label'))
            overflow = db.execute('SELECT overflow FROM policy').fetchone()[0]
            return Snapshot(series, overflow)
