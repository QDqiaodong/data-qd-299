# Cardinality-limited metrics counter with rotation and resumable scrapes

`Counter(path, limit)` keeps a fixed number of explicit metric series in a
local SQLite database (Python 3.9+, standard library only).  Labels beyond the
quota share one signed-64-bit `overflow` counter.  This version adds:

- **Generations**: every slot admission — including re-admitting a label after
  a rotation — gets a library-unique, monotonic positive `generation`.
- **Online rotation**: `rotate(outgoing, incoming)` retires the current
  `outgoing` generation at its ending count and admits `incoming` at zero under
  a fresh generation, all in one committed transaction.
- **Resumable scrapes**: `begin_scrape()` freezes a point-in-time frame of
  active generations, pending retired generations and `overflow`;
  `read_scrape()` pages the immutable frame by generation with persisted
  cursors; `ack_scrape()` releases exactly the retired details the frame
  delivered.  A collector can save `(frame_id, next_after)` and resume in a
  new process.
- **Cumulative `snapshot().retired`** (sum of all retired ending counts) and
  `snapshot().total = active series + overflow + retired`, in arbitrary Python
  precision.

The original `Counter(path, limit)`, `observe`, `snapshot`, `Snapshot(series,
overflow)` construction/comparison and the `demo.py` output are unchanged.
Databases written by the old version open directly: existing labels and counts
are preserved, and their initial generations are assigned once, sorted by
label.  Upgrade only after all old-version processes have stopped.

## Run the tests and demo

```sh
python3 -B -m unittest -v test_cardinality   # legacy behavior regression
python3 -B -m unittest -v test_scrape_contract
python3 -B demo.py
python3 -B scrape_walkthrough.py            # concise live numbers
python3 -B scrape_walkthrough.py --scale    # also 16,384-label heap/disk probe (~40s)
```

## Minimal scrape collector

A trusted collector owns at most one open frame per database.  Save the frame
id and the last `next_after` somewhere **its own storage** (a file, a queue,
…); the library also persists the read prefix inside the database, so a
killed collector can resume.

```python
import json
from pathlib import Path
from cardinality import Counter, ScrapeError

db = Counter("metrics.db", limit=2)
db.observe("front", 2)
db.observe("api", 5)

# 1. Open (or recover) the one unconfirmed frame.  If a frame is already open
#    this returns its same id and frozen overflow.
frame_id, overflow = db.begin_scrape()

# Persist the frame id before reading, so a crash never loses the frame.
Path("cursor.json").write_text(json.dumps({"frame_id": frame_id, "after": None}))

rows, next_after = db.read_scrape(frame_id, after=None, limit=64)
while next_after is not None:
    # 2. Persist the cursor BEFORE processing/Storing this page.  next_after is
    #    always the generation of the page's last row and is the only legal
    #    resume cursor (guessing a later generation raises
    #    ScrapeError(reason="unread_cursor")).
    Path("cursor.json").write_text(json.dumps({"frame_id": frame_id,
                                              "after": next_after}))
    # ... write rows to the collector's own durable storage ...
    rows, next_after = db.read_scrape(frame_id, after=next_after, limit=64)

# The final page returned ((), None) for an empty frame, or a short page with
# next_after=None.  Only now, after every page is safely stored, confirm:
ack = db.ack_scrape(frame_id)   # True on first ack; False when replaying the
                                # most recently acked frame id.
```

Rules enforced by the library:

- Pages are `(generation, label, count, state)` tuples ordered by
  `generation`; `state` is `'active'` or `'retired'`.  A frame is a frozen
  copy, so re-reading the same page after writes, rotations or a process restart
  returns identical rows.
- `read_scrape(frame_id, after=..., limit=...)`: `limit` is a strict integer
  in `1..64` (booleans are rejected); `after` must be `None` or a `next_after`
  previously handed out for this frame.  Reading a closed/unknown frame or
  acking an id that is neither the current frame nor the latest acked id
  raises `ScrapeError(reason="unknown_frame")`.
- `ack_scrape` refuses with `ScrapeError(reason="incomplete_frame")` until the
  `next_after is None` page has been read (an empty frame must still be read as
  `((), None)`).  Replaying the latest successful ack id returns `False` and
  does not touch the current frame.
- Ack releases only the retired generations delivered as `state='retired'` in
  that frame.  A generation reported as `'active'` in an earlier frame is
  retired at a later commit and its ending value arrives in the **next**
  frame — even if the same label name was re-admitted under a new generation.

## Rotation and the retirement backlog

```python
# Slots must be full; outgoing must be active; incoming must be unadmitted;
# labels follow the same nonempty <=128 UTF-8-byte rule as observe.
new_generation = db.rotate("api", "worker")   # -> fresh positive generation
db.observe("worker", 4)                       # counts on the new generation
db.observe("api", 1)                          # old name not re-admitted -> overflow
db.rotate("worker", "api")                    # same label, yet another generation
db.observe("api", 7)
```

Up to **64 unreleased retired generations** are retained (including retirements
that have not yet appeared in any frame).  At the limit, a valid `rotate`
raises `ScrapeError(reason="retirement_backlog_full")`; `observe`, snapshots
and page reads keep working.  Recovery is collector-driven:

1. Finish reading the **current** frame and ack it.  A frame that was frozen
   before the retirements contains none of them, so acking it frees nothing.
2. Call `begin_scrape()` to get the next frame, which actually carries the
   pending retired rows, drain all pages and ack it.  That releases the
   backlog slots.
3. Retry the same `rotate(...)` call.  A rejected rotation is atomic: it has
   consumed no generation and changed no counts.

`Snapshot.retired` stays the cumulative sum of all retired ending counts even
after the details are acknowledged and discarded from the frame tables;
`Snapshot.total` remains the exact sum of active series, overflow and retired
totals.

## Concurrency and the cut callback

`begin_scrape(*, after_cut=None)` freezes and commits the frame before invoking
`after_cut`.  The callback therefore runs with no database transaction or lock
held: while it is parked (for example on a cross-process synchronization
event), independent processes can commit `observe` and `rotate`.  If the
callback raises, the original exception propagates; the new frame is either
already fully committed and recoverable or was never published — never a
half-frame, and no retirement detail is acknowledged or count changed.  The
callback must not call back into this library.

Multiple processes may call the write entries; every sequence allocation and
state change is atomic under `BEGIN IMMEDIATE`, and lock contention retries
via the SQLite busy timeout.

## Verification highlights

`test_scrape_contract.py` covers the three acceptance scenarios, including a
fork-based two-process run with `multiprocessing.Event` sync points (no
sleep-based blocking checks), force-kill of the collector and cursor recovery
after reopen.  Measured on the development machine (CPython 3.11, SQLite
3.40):

- 16,384 distinct ~128-byte labels: `begin_scrape` tracemalloc peak net
  increase ≈ 4 KiB and one `read_scrape(limit=64)` ≈ 29 KiB (budget 1 MiB);
  all 16,384 rows page out exactly once in generation order.
- 8,192 `observe` calls on one hot active generation with an open frame:
  the test directory's byte count changed by **0** bytes (budget 64 KiB); the
  frozen frame keeps the old count while the post-ack frame returns the full
  cumulative value.
- The acceptance-1 sequence yields frame rows
  `front=2(active,gen1)`, `api=5(active,gen2,frozen)` on the first frame,
  then `api=8(retired,gen2)`, `worker=4(retired,gen3)`,
  `api=7(active,gen4)` with `overflow=3`; afterwards
  `retired=12`, `total=24`.
