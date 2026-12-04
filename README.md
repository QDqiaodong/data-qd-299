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
- **Crash-safe collector handoff**: `source.handoff_to(target)` seals the
  retiring source, merges its final ledger into the target exactly once across
  retries and process exits, then keeps the source readable but permanently
  unwritable.
- **Two-ledger persistent spool**: `MetricSpool(path, destinations,
  producers, window)` caches whole observation packets in its own SQLite file
  and forwards each packet independently to two opened `Counter` ledgers with
  per-producer credit windows, per-target contiguous progress, persisted
  per-packet receipts (actual generation or `overflow`), crash-safe
  exactly-once delivery and receipt-confirmed release.  One target stopping
  (gap, count overflow, handoff frozen/closed) never blocks the other target
  or other producers.
- **Overflow diagnostics**: `open_overflow_window`/`close_overflow_window`
  keep a capacity-bounded weighted summary of overflow label weights with
  honest integer intervals; `merge_overflow_reports` combines up to eight
  libraries; `install_overflow_capture` and `observe_with_sample` retain a
  small, budgeted number of certified diagnostic payloads.

The original `Counter(path, limit)`, `observe`, `snapshot`, `Snapshot(series,
overflow)` construction/comparison and the `demo.py` output are unchanged.
Databases written by the old version open directly: existing labels and counts
are preserved, and their initial generations are assigned once, sorted by
label.  Upgrade only after all old-version processes have stopped.

## Run the tests and demo

```sh
python3 -B -m unittest -v test_cardinality   # legacy behavior regression
python3 -B -m unittest -v test_scrape_contract
python3 -B -m unittest -v test_handoff_contract
python3 -B -m unittest -v test_overflow_diagnostics
python3 -B -m unittest -v test_metric_spool  # two-ledger persistent spool
python3 -B -m unittest -v test_archive       # cross-node frame archive + thresholds
python3 -B -m unittest -v test_routed_move  # two-shard namespace migration
python3 -B demo.py
python3 -B scrape_walkthrough.py            # concise live numbers
python3 -B scrape_walkthrough.py --scale    # also 16,384-label heap/disk probe (~40s)
python3 -B spool_walkthrough.py            # gap / capacity reject / receipt recovery (Chinese lines)
python3 -B archive_walkthrough.py          # gap fill / threshold flip / 1 MiB & 512 KiB probes
python3 -B move_walkthrough.py             # namespace move: kill/resume, preview, switch & cancel branches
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

## Decommissioning a collector: `handoff_to`

When one of several collection processes on the same machine is retired, its
final cumulative ledger is merged into a still-running database without ever
copying or moving either file:

```python
from cardinality import Counter, HandoffError

source = Counter("metrics-old.db", limit=4)   # the process being retired
target = Counter("metrics.db", limit=3)       # still receiving observations

try:
    applied = source.handoff_to(target)
except HandoffError as exc:
    ...   # see the reason table below
```

The source moves through three persisted states, so any process exit is
recoverable by simply re-calling the **same** method:

1. **active** — normal collection.  The call first checks that no scrape work is
   outstanding (no unconfirmed frame, no retired generation that a frame has not
   confirmed yet).  If anything is pending it raises
   `HandoffError(reason="source_scrape_pending")` and the source stays fully
   writable; finish and ack the current frame, then retry.
2. **frozen** — the source is sealed in its own committed transaction that
   contains every count committed so far, and the one target it may ever merge
   into is recorded.  `observe`, `rotate` and `begin_scrape` now raise
   `HandoffError(reason="source_frozen")`, even through handles that were
   already open in another process; `snapshot()` stays readable.  A writer that
   races the freeze either commits first and is included, or is refused.
3. **closed** — after the target merge commits, the source is permanently
   unwritable (`HandoffError(reason="source_closed")`) but remains open for
   `snapshot()` reads as the decommissioned ledger archive.

### When to retry the same target, and when not to

- **Always retry the same `target`** after a process exit, a `before_apply` /
  `after_apply` exception, or any transient failure.  The handoff is keyed by a
  persistent database identity: the target merge is idempotent and happens at
  most once.  The call returns `True` only when *that* call performed the
  merge; it returns `False` when the merge was already present (the call just
  observed it or finished closing the source).
- **Never point a frozen/closed source at a different target** — that raises
  `HandoffError(reason="target_conflict")` and changes neither database.  This
  survives closing and reopening every process.

### Target accounting (one atomic transaction)

For each active source label: a label already active on the target accumulates
onto the target's **existing generation**; the remaining labels compete for the
free slots in **UTF-8 byte order**, and admitted ones keep their original count
(zero included) under a fresh target generation.  Labels that do not fit, plus
the source's `overflow`, are added to the target `overflow`.  The source's
cumulative `retired` is added to the target's cumulative `retired` at arbitrary
precision, but creates no retired detail, scrape row, backlog entry or slot.

A target already holding an open frame keeps serving that frame's frozen,
pre-merge contents; only a frame opened after the merge shows the new values.
Independent target `observe`/`rotate`/scrape activity continues normally, and
the merge is judged against the target state as of its own commit — so
`snapshot().total` grows by exactly the source's final `total`.

If any target active count or the shared `overflow` would exceed the signed
64-bit ceiling, the call raises
`HandoffError(reason="target_count_overflow")`: the target transaction rolls
back with no count, generation or scrape change (no partial apply), and the
source is returned to the writable **active** state.

### Recovering writes after a target rejection

```python
try:
    source.handoff_to(target)
except HandoffError as exc:
    if exc.reason == "target_count_overflow":
        # Nothing was applied; the source is writable again.  Fix the target
        # (e.g. rotate/retire the saturated series, or choose a roomier target)
        # and re-issue the handoff — counts added after the rejection are
        # included in the next attempt.
        source.observe("api", 1)
    elif exc.reason == "target_inflow_full":
        # The target already merged 64 distinct sources; the source is likewise
        # writable again.  Pick a different target database.
        ...
```

### Callbacks

`before_apply()` runs at most once, only on the call whose freeze commit first
persisted, before any target application; a same-target retry never reruns it.
`after_apply()` runs only on the call that actually applied the merge, after it
is publicly visible and while the source is still non-writable.  Both run
outside any database transaction and hold no locks (so independent processes
can keep working), and must not touch these databases; an exception propagates
as itself and a same-target retry continues the handoff.

Handoff is available for limits `0..16384` on both libraries; larger legacy
quotas keep the pre-handoff API.  Passing the instance itself as the target or
an unsupported quota raises `ValueError`.  Upgrade only after all old-version
processes have stopped.

## Fan-out to two ledgers: `MetricSpool`

A collection process must deliver every packet to **both** a node ledger and a
global ledger.  `MetricSpool` keeps one durable packet buffer in its own
SQLite file and drives two already-open `Counter` objects independently: a
failure on one target (missing sequence, a count ceiling, or a handoff
seal/close) never stops the other target, other producers, or enqueueing.

```python
from cardinality import Counter, MetricSpool, SpoolError

edge = Counter("edge.db", limit=2)     # node ledger
global_ = Counter("global.db", limit=2)  # global ledger

spool = MetricSpool(
    "spool.db",
    destinations={"edge": edge, "global": global_},  # exactly two named Counters
    producers=("node-a",),                           # 1..8 distinct names
    window=2,                                        # 1..32 credit window
)
```

Names (destination and producer) are nonempty UTF-8 strings of at most 32
bytes; `window` and `drain(..., limit=...)` are strict ints (booleans are
rejected); both target limits must be `0..16384`.  The spool database and the
two target files are three distinct ordinary files using SQLite's default
DELETE journal mode; the files are never migrated, copied or opened through
aliases.  Reopening with the same path reconciles the persisted window,
producer set and destination names (dict/tuple order may differ); each
destination name is bound to the target database's immutable `db_identity`.
Rebinding a name to a different library raises
`SpoolError(reason="target_conflict")`; a window/producer/name-set mismatch or
bad parameter raises `ValueError`.

### Buffering with per-producer windows

Each producer numbers packets from 1; `(producer, seq)` identifies one
packet.  After the producer has released through `r`, seqs `r+1 .. r+window`
may be cached in any arrival order — a later packet arriving first does not
take the slot of an earlier missing seq.

```python
spool.put("node-a", 2, (("ok", 7),))                 # -> "queued" (seq 1 missing)
spool.put("node-a", 2, (("ok", 7),))                 # -> "duplicate"
spool.put("node-a", 2, (("ok", 8),))                 # SpoolError("packet_conflict")
spool.put("node-a", 3, (("ok", 1),))                 # SpoolError("outside_window")
spool.put("node-a", 1, (("ok", 3), ("spill", 4), ("stuck", 2)))  # -> "queued"
```

`put` returns `'queued'` for a new packet, `'duplicate'` for an identical
packet still buffered, and `'released'` for any legal seq at or below the
released position (old packets are not kept or compared).  A failed
validation/window/conflict call changes no state; a successfully cached
packet survives reopening.

### Independent, atomic, exactly-once delivery

```python
through, blocked = spool.drain("edge", "node-a")
# (0, "gap")  -- seq 1 is the next expected and was not cached yet
through, blocked = spool.drain("global", "node-a")
# global applies seq 1 and seq 2 independently -> (2, "gap") once the
# next seq is missing and the per-call limit (default 32) is not reached.
```

`drain(destination, producer, limit=32, *, after_apply=None)` only ever tries
the next contiguous seq for that target/producer; it never skips a gap.  It
returns `(through, blocked)` where `through` is the target's persisted
contiguous committed position (initial 0) and `blocked` is:

- `'gap'` — the next packet is not cached (also when all legal seqs are spent
  before the call limit);
- `'count_overflow'` — a count or generation would cross the signed-64
  ceiling.  **The whole packet rolls back on that target**: none of its
  observations, active counts, `overflow`, diagnostic-window weights, the
  delivery position or the exactly-once marker survive.  The other target is
  unaffected and the operator can repair the target with the existing
  `rotate`/… entry points and retry the same packet;
- `'source_frozen'` / `'source_closed'` — the target is inside or finished a
  `handoff_to` lifecycle; previous commits and receipts stay readable;
- `None` — the call submitted up to `limit` new packets and stopped at the
  cap.

Each packet is applied to a target inside that target's own transaction that
also inserts a persistent delivery marker keyed by the spool identity.  Two
processes draining the same target/producer (or a drain retried after any
process exit) therefore book every packet at most once; a marker carrying the
captured receipt also covers the tiny crash window between the target commit
and the spool record.  `after_apply(destination, producer, seq)` runs only in
the call whose target transaction actually made the packet book, after the
result is publicly visible and before `drain` returns, with no transaction or
lock held and must not touch these databases; an exception propagates
unchanged and a retry never re-fires the callback for an already committed
seq.

### Receipts, producer confirmation and release

```python
progress = spool.progress("node-a")
# {"released": 0, "applied": {"edge": 2, "global": 2}}

receipt = spool.receipt("node-a", 1)
# {"edge":   (("ok", 1), ("spill", None), ("stuck", None)),
#  "global": (("ok", 1), ("spill", None), ("stuck", 2))}
```

Each tuple follows packet order and records the label actually admitted plus
the **generation used at apply time**; an observation that wrote the shared
`overflow` is `None`.  Receipts are frozen at application time, so reopening,
a same-name label being re-admitted under a new generation, or a later
rotation never changes them (a receipt can still name a generation that has
since retired).  `receipt` raises `SpoolError("pending")` until **both**
targets committed the seq, and `SpoolError("released")` after the prefix is
released and cleaned.

The producer saves every receipt it needs in its **own** durable storage and
only then returns credit:

```python
spool.release("node-a", 1)   # both targets are at >= 1 -> returns 1
spool.release("node-a", 1)   # replay of the current/earlier position -> 1
spool.put("node-a", 3, ...)  # r is now 1, window 2 allows seqs 2..3 -> "queued"
```

`release(producer, through)` raises `SpoolError("not_delivered")` unless every
destination has committed through `through`; in that case nothing is released
and no window credit is added.  Releasing deletes the confirmed packets and
their receipts from the spool and the bounded delivery markers from the
targets, so steady-state disk use is bounded by `producers × window × 32
observations × 128-byte labels` — no per-history-packet or per-observation
record accumulates.  Replaying release or re-sending a released seq is safe
and returns/acts on the current position.

### Continuing after a missing receipt or a killed process

- **Gap / reorder**: a `(0, "gap")` result is not an error — cache the earlier
  seq with `put` and call `drain` again; the contiguous walk then proceeds.
  Later cached packets for the same producer and other producers keep moving
  on every target.
- **Target capacity rejection**: `(through, "count_overflow")` leaves the
  packet untouched on that target.  Repair it through the existing API (for
  example `target.rotate(saturated_label, fresh_label)` after opening a
  diagnostic window if needed), then call `drain` with the same packet; the
  successful retry records the real generations/`overflow` in the receipt.
- **Receipt not saved before exit / drain process killed**: the target commit,
  marker and spool receipt/progress are all durable before `after_apply` (and
  before `drain` returns).  Reopen `MetricSpool` with the same three paths
  and configuration, call `progress`/`receipt` to recover the actual results,
  save the receipts in producer storage, then `release`.  A concurrent or
  retried `drain` converges to the same positions, applies no packet twice and
  does not re-run `after_apply` for a seq already booked.  The cross-process
  kill/recovery sequence is exercised in
  `test_metric_spool.AcceptanceTwoCrossProcessTests`; the short Chinese
  walkthrough `python3 -B spool_walkthrough.py` prints the whole gap →
  rejection → repair → receipt → reopen → release loop with real values.

The spool never freezes a target or a collection frame: while an
`after_apply` callback is parked on a cross-process sync point, independent
processes can still `observe` the target directly and other producers can
`put`; an already open scrape frame keeps serving its frozen contents.  When a
destination later goes through `handoff_to` to `frozen`/`closed`,
`drain` reports `source_frozen`/`source_closed` at the next seq while
receipts for still-unreleased earlier packets remain readable.

## Migrating a namespace between two shards: `RoutedCounter`

A `RoutedCounter(path, *, shards, routes)` fronts exactly two already-open
`Counter` ledgers (two distinct shard names of 1..32 UTF-8 bytes, both quotas
`0..16384`) with one small routing SQLite file of its own — three independent
ordinary files on the same reliable local filesystem, all using SQLite's
default DELETE journal.  `routes` is the initial map of 1..8 managed
namespaces (1..16 lowercase ASCII letters/digits/`_`/`-`, first char a
letter) to shard names.  A managed label is `namespace/nonempty-suffix`; only
the first `/` identifies the namespace, while the whole label and increment
keep the original `observe` validation (≤128 UTF-8 bytes, strict positive
int64 increment; booleans rejected).

```python
from cardinality import Counter, RoutedCounter, MoveError

west = Counter("west.db", limit=4)
east = Counter("east.db", limit=3)
router = RoutedCounter(
    "router.db",
    shards={"west": west, "east": east},
    routes={"api": "west", "node": "west", "ops": "east"},
)
router.owner("api")          # 'west' — the currently published shard
router.observe("api/a", 5)   # -> ('west', 1)  (published shard, real generation;
                             #     the second item is None for shared overflow)
```

On first registration both ledgers are opened with a write transaction (so
writability is proved) and every **active** label must already be a managed
label whose initial route points at that shard; anything else is
`ValueError`.  The routing file, route map and each ledger's immutable
`db_identity` binding are persisted.  Reopening the same routing file with the
same two ledgers and initial configuration (dict order may differ) verifies
the identities and keeps using the **committed** routes — it never
reinitializes: binding a shard name to a different ledger file raises
`MoveError('shard_conflict')`, and a ledger already bound to another routing
set raises the same reason.

### Move lifecycle and crash continuation

```python
move_id = router.begin_move("api", "east")   # positive int64 id; -> 1
router.move_status()                         # (1, 'preparing', 0, 2)

# Prepare up to `limit` (1..32, bool rejected) not-yet-prepared labels,
# in UTF-8 byte order of the fixed batch (all active api/* labels captured
# at begin, with their original generations; at most 256).
router.step_move(move_id, limit=1)           # -> (1, 'preparing', 1, 2)

# The target ledger alone can serve the prepared item's (source generation,
# latest cumulative count); no source file, router file or process is needed.
east.preview_move(move_id, "api/a")          # -> (1, 5); updates with observes

router.finish_move(move_id)                  # only at ready == total
router.owner("api")                          # 'east'
```

Every `step_move` is one complete committed result and returns the fresh
`move_status()` tuple `(move_id, phase, ready, total)`; a process killed after
a step simply reopens the `RoutedCounter` with the same three files and calls
`step_move` again — prepared labels are neither lost nor reordered (the
fork/SIGKILL sequence is exercised in `test_routed_move.py` and printed by
`move_walkthrough.py`).  `begin_move` refuses the current shard or a bad
parameter with `ValueError`, a second concurrent move or a scrape opening
while a move is in flight with `MoveError('move_in_progress')`, a batch over
256 with `MoveError('too_many_members')`, and a destination that cannot
reserve the whole batch at once with `MoveError('no_capacity')`; a rejected
`begin_move` changes nothing.

While a move is open the whole namespace is still served by its source under
the published route and original generations.  Slot rules are enforced
atomically in the ledgers:

- selected batch labels stay active on the source and therefore keep occupying
  source slots; new labels of the moving namespace that were **not** in the
  fixed batch can only write the source `overflow`;
- the destination holds a reservation for the **whole batch size** (prepared
  and not-yet-prepared items count) in its own database, so new labels of the
  destination's existing namespaces spill to its `overflow` until the move
  ends; existing labels always accumulate;
- observations that actually reach `overflow` feed that shard's open
  diagnostic window exactly as before; a count-ceiling `OverflowError` rolls
  back the observation with no change to counts, previews, generations or
  diagnostic weights.

Previews are read-model rows in the **destination** ledger: each successful
`router.observe` on a prepared source label refreshes its stored count after
the source commit, so the preview never stays at the preparation-time value
and a rejected observation never reaches it.  `Counter.preview_move(move_id,
label)` returns `None` for an unprepared, revoked or finished item.

`finish_move` requires every item prepared and cancellation not started
(`MoveError('not_ready')` otherwise).  The cut is a crash-resumable saga
ordered source-capture/delete (+ one skipped source frame id) → destination
insert under **fresh destination generations** carrying the full cumulative
counts (+ one skipped destination frame id, reservation and previews removed)
→ one router transaction publishing the route and dropping the move metadata;
durable cut markers make a retried `finish_move` idempotent (no duplicate
generations or counts).  No retirement detail is generated and the same count
is never recorded in both ledgers: conservation is exact
(`west.total + east.total` is unchanged across the cut).  If the destination
lacks enough generations or either shard lacks frame ids for the skip
breakpoint plus the next frame, the call raises
`MoveError('sequence_exhausted')` before mutating anything and the move stays
in flight and cancellable.  Each shard's next real frame then has an id two
above the pre-move frame, so `MetricArchive` sees a physical frame-id gap and
treats the cross-boundary pair as evidence-insufficient (the walkthrough
prints `unknown ((2, 0, ('east', 'west')),)`).  Frames already open before
the move keep being read and acked through their own `Counter` handles;
`router.begin_scrape(shard)` is gated with `move_in_progress` while any move
is active.

### Cancelling

```python
router.cancel_move(move_id)          # -> (1, 'cancelling', 1, 2); idempotent
router.observe("api/a", 1)           # still ('west', 1); count 12 -> 13
router.step_move(move_id)            # undo prepared items in REVERSE prep
                                     # order, up to `limit` per call
router.step_move(move_id)            # final step -> None: previews cleared,
                                     # destination reservation released,
                                     # move metadata removed
router.move_status()                 # None
```

Cancellation keeps the original route, original generations and every count
accumulated during the move; it leaves no frame-id breakpoint (old and new
west frames pair consecutively, so the archive attributes the real delta —
the acceptance numbers are api/a 5 → 13 across the pair, known `8`).  Only
after the final cancel step releases the destination hold can the previously
blocked target label take a slot, starting from its **new** increment while
the earlier spilled amount remains in that ledger's `overflow`.  After either
terminal path the router keeps only the current routes and the monotonic id
metadata; no per-move copies remain.  `step_move`/`finish_move`/`cancel_move`
on any legal id that is no longer the current move raise
`MoveError('unknown_move')`.

### Minimal runnable example: continue after a process exit

```python
# move_resume_example.py — Python 3.9+, standard library + cardinality.py
import tempfile
from pathlib import Path

from cardinality import Counter, RoutedCounter

with tempfile.TemporaryDirectory() as tmp:
    d = Path(tmp)
    west_p, east_p, router_p = d / "west.db", d / "east.db", d / "router.db"

    west = Counter(west_p, limit=4)
    west.observe("api/a", 5)
    west.observe("api/b", 2)
    east = Counter(east_p, limit=3)
    east.observe("ops/used", 11)

    routes = {"api": "west", "ops": "east"}
    router = RoutedCounter(router_p,
                           shards={"west": west, "east": east},
                           routes=routes)
    move_id = router.begin_move("api", "east")
    print("begin:", move_id, router.move_status())      # begin: 1 (1,'preparing',0,2)

    # This process prepares only the first item and then exits (or is killed).
    # Every step is its own committed transaction; nothing is held in memory.
    print("step1:", router.step_move(move_id, limit=1))  # (1,'preparing',1,2)
    del router, west, east  # process boundary: drop all handles

    # ---- A new process reopens the SAME three files and initial config ----
    west2 = Counter(west_p, limit=4)
    east2 = Counter(east_p, limit=3)
    router2 = RoutedCounter(router_p,
                             shards={"east": east2, "west": west2},  # order may differ
                             routes=routes)
    print("resume:", router2.move_status())             # (1,'preparing',1,2)
    print("preview without west/router:",
          east2.preview_move(move_id, "api/a"))         # (1, 5)
    print("step rest:", router2.step_move(move_id))      # (1,'preparing',2,2)
    print("finish:", router2.finish_move(move_id))      # 'east'
    print("owner api:", router2.owner("api"))            # east
    print("west:", Counter(west_p, 4).snapshot())
    print("east:", Counter(east_p, 3).snapshot())

    # Cancel alternative (instead of finish): cancel_move(move_id);
    # repeatedly step_move until it returns None; then the destination hold is
    # released and a target-new label slots from its own new increment:
    #   router2.cancel_move(move_id)
    #   while router2.step_move(move_id) is not None: pass
    #   router2.observe("ops/new", 3)   # -> ('east', <fresh generation>)
```

The real fork + SIGKILL version of this resume (with the source and router
files physically hidden for the preview check and both switch/cancel
branches plus the archive continuity numbers) is
`python3 -B move_walkthrough.py`.

`python3 -B move_walkthrough.py` runs the full two-branch acceptance with real
fork-kill recovery and prints every headline value (independent preview
`(1, 12)` with the source/router files renamed away; reservation-blocked
`ops/new=13 → east overflow`; switch totals `24 + 40 = 64`, retired `3`
stays west, archive gap; cancel west `api/a=13` under gen 1, `ops/new=3`
slotted with `13` still overflow, archive delta `8`; and the one-empty-slot
`no_capacity` fixture).  `python3 -B -m unittest -v test_routed_move` covers
validation, identity conflicts, the fork/SIGKILL resume, ordering, both
branches, sequence exhaustion, cut-marker resume and concurrency.

## Cross-node continuous-threshold archive: `MetricArchive`

Fault review asks whether a metric label stayed over a threshold for several
sampling intervals **across nodes**.  Every node owns one `Counter`; the
collector pages frozen frames with the existing `begin_scrape()` /
`read_scrape()` / `ack_scrape()` flow, but frames may reach the archive out of
order (node `edge` may deliver tick 12 while its tick 11 is still missing).
`MetricArchive(path, *, sources)` stores those complete frames in its own
local SQLite file and turns the paired generation deltas into
`check(label, start, end, *, threshold, consecutive)` judgements.

- `sources` is a tuple of **1..8 distinct names**, each **1..32 UTF-8
  bytes**; one name is the operator-maintained binding to one node
  `Counter` (the archive never opens the Counter files itself).  Reopening
  the same file requires the same set; tuple order may differ.  Unrelated
  archives use different files.
- Logical coordinates are positive signed-64 integer ticks (adjacent ticks
  are one sampling interval); frame ids are the `Counter.begin_scrape()` ids
  and are positive signed-64 integers too.  Booleans are rejected wherever
  an integer coordinate/id/limit is expected.
- `archive.advance(latest_tick)` commits the retention frontier; the usable
  window is `[max(1, latest_tick - 63), latest_tick]` (64 coordinates).
  Repeating the same tick is idempotent; moving backwards raises
  `ValueError`.  Advancing deletes frames below the lower bound (and records
  the per-source evicted frame-id high-water mark); evicted coordinates can
  never be read back or refilled from old frames, including after reopen.
  Before the first `advance` every delivered coordinate is retained.
- `archive.ingest(source, tick, frame_id, overflow, pages)` imports one
  complete frozen frame.  `pages` is a one-shot iterable of the exact
  `(rows, next_after)` pages from `read_scrape()` (page size at most 64;
  rows `(generation, label, count, state)`, generations positive and strictly
  increasing across pages; at most 16,384 `active` and 64 `retired` rows;
  labels/counts follow the Counter frame constraints, counts may be 0).
  A non-final page must be non-empty with `next_after` equal to its last row
  generation; the final page has cursor `None`; only an empty frame may end
  with a single empty `((), None)` page; any page after the final page is a
  `ValueError`.  A stream that ends after a non-final page raises
  `ArchiveError('incomplete_frame')`; malformed parameters/page structure
  raise `ValueError`; exceptions from the pages iterator propagate unchanged.
  The whole import is one transaction: a failure, truncation or process exit
  before commit leaves only previously committed evidence.
- Range errors are raised **before** the pages iterator is consumed:
  `ArchiveError('expired')` for `tick < lower bound`,
  `ArchiveError('future')` for `tick > latest`.  At the same
  `(source, tick)`, an identical `(frame_id, overflow, all rows)` frame
  (canonical SHA-256 fingerprint independent of page boundaries) replays as
  `False`; a different id/content or a coordinate/id ordering contradiction
  raises `ArchiveError('frame_conflict')`.  When adjacent coordinates carry
  exactly consecutive frame ids, the generation chain is checked both ways
  for a late fill: every earlier active generation must match the same
  label's later active value or retired ending value with no count
  regression, and an earlier retired generation must not reappear.  A
  physical frame-id gap skips the content chain and simply makes the
  interval lack evidence.
- `check` returns `(status, intervals)` with
  `intervals = ((tick, known, missing), ...)` for ending ticks
  `start+1 .. end`.  A source contributes a known delta to an interval only
  when **both** endpoint frames exist **and** the later frame id is exactly
  the earlier id plus one.  For the queried label: each earlier active
  generation contributes `later_value - earlier_value` (its later value is
  the active count or the retired ending count); a generation newly present
  in the later frame contributes its full count (including a generation
  admitted and retired inside the interval); generations already retired in
  the earlier frame contribute nothing.  A paired source with no label
  change contributes the exact `0`; `known` is an arbitrary-precision Python
  integer sum and may exceed one count ceiling (and the signed-64 sum of the
  shared `overflow`, which cannot be attributed to a label, is never used).
  `missing` is the tuple of unpaired source names sorted by UTF-8 byte order.
  An interval with `known >= threshold` is **proven reached** even when
  `missing` is non-empty; an interval with `missing == ()` and
  `known < threshold` is **proven below**; all other intervals are
  evidence-insufficient.  `status` is `breach` if any window of
  `consecutive` intervals is all proven reached; otherwise `clear` if every
  such window contains a proven-below interval; else `unknown`.  All reads of
  one query run in a single SQLite read transaction, so a concurrent commit
  or advance cannot split a query across states.

The archive stores each frame's canonical record stream as one
zlib-compressed blob (labels are deduplicated only by compression, not by
row copy); ingestion pages are streamed into the compressor and the
chain/query scans parse blobs through a bounded chunked decompressor, so the
4,096-row × 128-byte-label resource probe in `test_archive.py` measures
≈ 856 KiB cumulative directory growth after the two-frame warm-up (budget
1 MiB) and ≈ 342 KiB / 97 KiB tracemalloc peak-net for the late-frame ingest
and the post-fill query (budget 512 KiB each) on CPython 3.11 / SQLite 3.40.

### Runnable example: page a frame, fill the gap, handle rejection

```python
import tempfile
from pathlib import Path

from cardinality import ArchiveError, Counter, MetricArchive

with tempfile.TemporaryDirectory() as tmp:
    tmp = Path(tmp)
    edge = Counter(tmp / "edge.db", 2)
    worker = Counter(tmp / "worker.db", 1)
    archive = MetricArchive(tmp / "archive.db", sources=("edge", "worker"))

    def collect(counter):
        """Freeze one frame, drain its pages, confirm it; keep the pages."""
        frame_id, overflow = counter.begin_scrape()
        pages, cursor = [], None
        while True:
            rows, next_after = counter.read_scrape(
                frame_id, after=cursor, limit=64)
            pages.append((rows, next_after))
            if next_after is None:
                break
            cursor = next_after
        counter.ack_scrape(frame_id)
        return frame_id, overflow, pages

    # edge ticks 10..13: api 5 -> 8 -> rotate out/in under a new gen 7 -> 8.
    edge.observe("front", 2)
    edge.observe("api", 5)
    e10 = collect(edge)
    edge.observe("api", 3)
    edge.rotate("api", "worker")
    edge.observe("worker", 4)
    edge.rotate("worker", "api")
    edge.observe("api", 7)
    e11 = collect(edge)
    edge.observe("api", 1)
    e12 = collect(edge)
    e13 = collect(edge)

    # worker api at 10..13 is 1, 5, 14, 14; its tick-11 frame is withheld.
    worker.observe("api", 1)
    w10 = collect(worker)
    worker.observe("api", 4)
    w11 = collect(worker)
    worker.observe("api", 9)
    w12 = collect(worker)
    w13 = collect(worker)

    def submit(source, tick, frame):
        frame_id, overflow, pages = frame
        return archive.ingest(source, tick, frame_id, overflow, iter(pages))

    for tick, frame in ((10, e10), (11, e11), (12, e12), (13, e13)):
        submit("edge", tick, frame)
    for tick, frame in ((10, w10), (12, w12), (13, w13)):
        submit("worker", tick, frame)

    status, intervals = archive.check("api", 10, 12, threshold=10,
                                      consecutive=2)
    print(status, intervals)
    # unknown ((11, 10, ('worker',)), (12, 1, ('worker',)))

    # A feed that ends on a non-final page is rejected atomically.
    w11_rows = [row for page_rows, _ in w11[2] for row in page_rows]

    def truncated_pages():
        yield ((w11_rows[0],), w11_rows[0][0])

    try:
        archive.ingest("worker", 11, w11[0], w11[1], truncated_pages())
    except ArchiveError as exc:
        print("rejected:", exc.reason)
    # rejected: incomplete_frame

    # Re-send the gap frame complete, regrouped into different pages.
    def repage(rows, size=2):
        pages = []
        for i in range(0, len(rows), size):
            chunk = tuple(rows[i:i + size])
            pages.append((chunk, None if i + size >= len(rows)
                          else chunk[-1][0]))
        return pages

    print("fill:", archive.ingest("worker", 11, w11[0], w11[1],
                                   iter(repage(w11_rows))))
    # fill: True
    print("replay:", archive.ingest("worker", 11, w11[0], w11[1],
                                    iter(w11[2])))
    # replay: False

    status, intervals = archive.check("api", 10, 12, threshold=10,
                                     consecutive=2)
    print(status, intervals)
    # breach ((11, 14, ()), (12, 10, ()))
    print("threshold 11:",
          archive.check("api", 10, 12, threshold=11, consecutive=2)[0])
    # threshold 11: clear

    archive.advance(74)  # window [11, 74]; coordinate 10 is evicted
    try:
        archive.check("api", 10, 12, threshold=10, consecutive=2)
    except ArchiveError as exc:
        print("after advance:", exc.reason)
    # after advance: expired
```

`python3 -B archive_walkthrough.py` runs the same story with real return
values plus the resource probe; `python3 -B -m unittest -v test_archive`
covers the cross-process kill/recovery, conflict fixtures, validation and the
disk/heap budgets.

## Short-term overflow diagnostics and targeted capture

When the shared `overflow` keeps growing, a short investigation can attribute
that growth without retaining every overflow observation.  The caller opens
and closes each window explicitly (no machine-clock window), and the library
persists a bounded weighted Misra-Gries summary: at most `capacity` label rows
per window, exact total weight, and honest integer intervals for every label.

### 1. Open the same window on every library and merge the reports

```python
from cardinality import Counter, merge_overflow_reports

libs = [Counter("metrics-a.db", limit=4), Counter("metrics-b.db", limit=4)]
window_id, capacity = 1, 4
for lib in libs:
    lib.open_overflow_window(window_id, capacity=capacity)

# ... normal collection continues; only successful overflow observations
#     (including observe_with_sample calls) feed the open window ...

reports = [lib.close_overflow_window(window_id) for lib in libs]
roster = [report["source_ids"][0] for report in reports]
merged = merge_overflow_reports(reports, expected_sources=roster)
# merged: window_id, capacity, source_ids (sorted), exact weight, bounds as
# {label: (lower, upper)}, and omitted_upper.  A label absent from bounds is
# covered uniformly by the interval (0, omitted_upper); every interval width
# is at most weight // capacity and the totals may exceed signed int64.
```

`merge_overflow_reports` accepts 1..8 single-library reports whose window id
and capacity all match, and requires exactly one report per distinct id on the
operator roster; missing, duplicate, unexpected or mixed inputs raise
`ValueError`.  Reports are diagnostic inputs only — the libraries keep
counting independently.  The most recently closed window stays re-readable
after a reopen until the next window opens; window ids must be strictly
increasing and only one window may be open per library at a time.

### 2. Install a capture and observe the sample refusals

```python
threshold, total_limit, per_label_limit = 150 * 2 * 10**16, 2, 1
for lib in libs:
    lib.install_overflow_capture(
        merged, threshold, total_limit, per_label_limit)

result, status = libs[0].observe_with_sample(
    window_id, "burst", 2 * 10**16, b"diagnostic payload")
# result is the normal observe return value (None for an overflow write).
# status, in order:
#   stale_window   - no capture installed for this window id
#   not_overflow   - the observation entered an active series
#   not_certified  - the label is unlisted or its report lower bound < threshold
#   capture_budget - the total sample budget is spent
#   label_budget   - this label's per-label budget is spent
#   captured       - one (label, payload) sample was retained
samples = libs[0].read_overflow_samples(window_id)   # submission order
```

Only `captured` retains a sample, at most one per call regardless of the
increment size; budget refusals suppress the sample only, while the legitimate
observation still counts.  The count and the sample commit together, so a
count that hits the 64-bit ceiling rolls back without consuming budget.  A new
successful installation replaces the previous configuration and all of its
samples; opening another statistics window does not.  Samples and budgets are
persisted, so multiple processes sharing one database can never exceed them.
The diagnostic API is available for limits `0..16384`; payloads are 1..512
bytes.  A window already accumulated stays closeable and readable after the
library is sealed or decommissioned by a handoff, but a sealed/closed library
rejects new windows, captures and observations with the existing
`HandoffError` reasons.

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
- `test_metric_spool.py` mirrors the three spool acceptance scenarios with
  real fork children and `multiprocessing.Event` sync points: the parked
  `after_apply` kill plus two concurrent continuations book global seq 2
  exactly once (`ok=31, stuck=32, overflow=4`), receipts keep the
  pre-rotation global `ok` generation, and the global handoff reports
  `source_frozen` then `source_closed` for seq 3 while the unreleased seq 2
  receipt stays readable.  In the disk probe (window 2, two zero-slot
  targets, 16 warm-up + 192 packets × 32 × 128-byte labels, every packet
  delivered/receipted/released) the three databases' **net growth during
  the sustained 192-packet phase is 0 bytes** (budget 128 KiB), and the spool
  packet/receipt tables and target marker tables end empty with
  `released=applied=208` on both ledgers.
- `test_routed_move.py` (18 tests) mirrors the routed-namespace acceptance:
  a fork child prepares `api/a` with `limit=1` and is SIGKILLed after the
  durable step, the reopened router shows exactly one prepared item, the
  target-only preview returns `(source gen 1, 12)` while the source and
  router files are renamed away, a `MAX_COUNT` increment rolls back with no
  preview/count change, the batch reservation sends `ops/new=13` to east
  overflow and the unselected `api/new=6` to west overflow, the frozen frames
  deliver `node/old=3` as retired and the two windows weight exactly 10/13;
  the switch branch lands `api/a=12`/`api/b=2` on east under fresh
  generations (2/3), keeps retired 3 on west, conserves `24+40=64`, skips
  frame ids 1→3 on both ledgers so `MetricArchive` reports
  `((2, 0, ('east', 'west')),)` unknown; the cancel branch keeps west
  `api/a=13` on generation 1, clears the preview, releases the hold so
  `ops/new=3` slots under east generation 2 with the old 13 still in
  overflow, and the consecutive west frame pair gives archive known delta
  8 (`breach` at threshold 8, `clear` at 9).  `move_walkthrough.py` prints
  the same values from the public entries and self-asserts them; the full
  suite is 91 tests green.
