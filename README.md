# Cardinality-limited metrics counter

`Counter.observe(label, increment)` attributes a positive integer count to a tracked label until the database's explicit series quota is full. Previously admitted labels continue accumulating their own counts. New labels then add to one shared overflow counter. Admission and counting run in the same SQLite write transaction. `snapshot()` returns a consistent view of both explicit series and overflow, so readers can recover the exact sum of accepted increments.

The first admitted labels keep their slots across restarts. The limit is fixed for a database, including zero for overflow-only use. Per-series and overflow counts must fit signed 64-bit integers; an increment beyond that range is refused. The combined total uses Python integers. Overflow contributions retain their counts without retaining their original labels.

## Run locally

Python 3.9+ with SQLite and the standard library. The demo uses synthetic service counters stored in a temporary database.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
tracked=api:9,worker:3 overflow=10 total=22 explicit_series=2
```
