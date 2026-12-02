#!/usr/bin/env python3
"""Short live demonstration of the rotation/scrape contract.

Prints actual values for:
  1. slow first page recovery and same-label re-admission under a new generation
  2. retirement backlog rejection and recovery via the delivering frame
  3. (--scale) tracemalloc heap peaks for a 16,384-label frame/page and the
     directory byte growth from 8,192 observes on one hot generation

Only the Python standard library and the local cardinality module are used.
"""

import gc
import sys
import tempfile
import threading
import tracemalloc
from pathlib import Path

from cardinality import (
    RETIREMENT_BACKLOG_LIMIT,
    Counter,
    ScrapeError,
)


def drain(store, frame_id, page_size=64):
    rows = []
    cursor = None
    while True:
        page, cursor = store.read_scrape(frame_id, after=cursor, limit=page_size)
        rows.extend(page)
        if cursor is None:
            return rows


def demo_old_page_and_same_name_generation():
    print('\n== 1. 旧页恢复与同名新代 (cross-process proof lives in test_scrape_contract) ==')
    tmp = Path(tempfile.mkdtemp(prefix='card-walk-1-'))
    path = tmp / 'metrics.db'
    store = Counter(path, 2)
    store.observe('front', 2)
    store.observe('api', 5)
    store.observe('other', 2)  # unadmitted -> overflow

    cut_ready = threading.Event()
    release_cut = threading.Event()

    def writer_burst():
        # Runs while begin_scrape's after_cut callback is parked.
        cut_ready.wait(30)
        w = Counter(path, 2)
        w.observe('api', 3)                    # old api 5 -> 8
        w.rotate('api', 'worker')             # retire old api @8 (gen 2)
        w.observe('worker', 4)                # worker gen 3 = 4
        w.observe('api', 1)                    # old name -> overflow 2 -> 3
        w.rotate('worker', 'api')             # retire worker @4 (gen 3)
        w.observe('api', 7)                    # new api gen 4 = 7
        release_cut.set()                      # let the callback return

    worker = threading.Thread(target=writer_burst)
    worker.start()

    def after_cut():
        cut_ready.set()
        release_cut.wait(30)

    frame_id, overflow = store.begin_scrape(after_cut=after_cut)
    worker.join(30)

    page1, cursor = store.read_scrape(frame_id, None, limit=1)
    print('first page (limit=1):', page1, ' next_after=', cursor,
          ' frame overflow frozen =', overflow)
    page2, end = store.read_scrape(frame_id, after=cursor)
    print('resume from saved cursor:', page2, ' next_after=', end)
    print('ack frame1 before end would fail; now ack ->', store.ack_scrape(frame_id))

    frame2, overflow2 = store.begin_scrape()
    rows2 = drain(store, frame2, page_size=2)
    print('frame2 overflow =', overflow2, ' rows =', rows2)
    print('replay ack(frame1) ->', store.ack_scrape(frame_id), '(current frame untouched)')
    print('ack frame2 ->', store.ack_scrape(frame2))

    frame3, overflow3 = store.begin_scrape()
    print('frame3 rows =', drain(store, frame3), ' overflow =', overflow3)
    store.ack_scrape(frame3)

    snap = store.snapshot()
    print('snapshot series =', snap.series, ' overflow =', snap.overflow,
          ' retired =', snap.retired, ' total =', snap.total)


def demo_backlog():
    print('\n== 2. 未确认退役积压拒绝及恢复 ==')
    tmp = Path(tempfile.mkdtemp(prefix='card-walk-2-'))
    path = tmp / 'backlog.db'
    store = Counter(path, 1)
    store.observe('L0', 1)
    frame0, _ = store.begin_scrape()  # frozen before the retirements

    current = 'L0'
    for i in range(RETIREMENT_BACKLOG_LIMIT):
        current = 'L%d' % (i + 1)
        store.rotate('L%d' % i, current)

    try:
        store.rotate(current, 'L65')
    except ScrapeError as exc:
        print('65th rotation rejected: reason =', exc.reason)
    print('active label still counts:', store.observe(current, 5),
          store.snapshot().series)

    print('read+ack pre-retirement frame0:',
          store.read_scrape(frame0)[0], '->', store.ack_scrape(frame0))
    try:
        store.rotate(current, 'L65')
    except ScrapeError as exc:
        print('retry after ack(frame0) still rejected: reason =', exc.reason)

    frame1, _ = store.begin_scrape()
    try:
        store.read_scrape(frame1, after=60)
    except ScrapeError as exc:
        print('early resume with in-frame later generation: reason =', exc.reason)
    rows = drain(store, frame1, page_size=17)
    print('delivering frame1 rows =', len(rows),
          ' (retired rows =', sum(r[3] == 'retired' for r in rows), ')')
    print('ack frame1 ->', store.ack_scrape(frame1))
    print('retry same rotation now succeeds, new generation =',
          store.rotate('L64', 'L65'))
    snap = store.snapshot()
    print('snapshot retired =', snap.retired, ' total =', snap.total)


def _peak_net(call):
    gc.collect()
    tracemalloc.start(25)
    try:
        baseline, _ = tracemalloc.get_traced_memory()
        result = call()
        _, peak = tracemalloc.get_traced_memory()
        return max(0, peak - baseline), result
    finally:
        tracemalloc.stop()


def demo_scale_probes():
    print('\n== 3. 堆峰值与单标签压力文件变化 (--scale) ==')
    tmp = Path(tempfile.mkdtemp(prefix='card-walk-3-'))

    big = tmp / 'big.db'
    store = Counter(big, 16384)
    for i in range(16384):
        label = ('l%05d-' % i) + 'a' * 121  # exactly 128 UTF-8 bytes
        store.observe(label, 1)
    begin_peak, (frame_id, _) = _peak_net(lambda: store.begin_scrape())
    read_peak, (page, nxt) = _peak_net(lambda: store.read_scrape(frame_id, None, 64))
    seen = drain(store, frame_id)
    print('16384 labels: begin_scrape peak net +%.1f KiB (limit 1024 KiB); '
          'one page peak net +%.1f KiB' % (begin_peak / 1024, read_peak / 1024))
    print('pagination rows =', len(seen), ' unique generations =',
          len({r[0] for r in seen}), ' ordered =',
          [r[0] for r in seen] == list(range(1, 16385)),
          ' first page =', page[:1], ' next_after =', nxt)
    store.ack_scrape(frame_id)

    hot_dir = tmp / 'hot'
    hot_dir.mkdir()
    hot = hot_dir / 'hot.db'
    hot_store = Counter(hot, 1)
    hot_store.observe('hot', 1)
    hot_frame, _ = hot_store.begin_scrape()
    hot_store.read_scrape(hot_frame)  # deliver the only (final) page

    def dir_bytes():
        return sum(p.stat().st_size for p in hot_dir.rglob('*') if p.is_file())

    before = dir_bytes()
    for _ in range(8192):
        hot_store.observe('hot', 1)
    after = dir_bytes()
    print('hot generation 8192 observes: directory bytes %d -> %d '
          '(net %+d bytes; limit 65536); frozen frame = %s'
          % (before, after, after - before,
             hot_store.read_scrape(hot_frame)[0]))
    hot_store.ack_scrape(hot_frame)
    next_frame, _ = hot_store.begin_scrape()
    print('frame after confirmation reports cumulative =',
          drain(hot_store, next_frame))
    hot_store.ack_scrape(next_frame)


if __name__ == '__main__':
    demo_old_page_and_same_name_generation()
    demo_backlog()
    if '--scale' in sys.argv:
        demo_scale_probes()
    else:
        print('\n(skip 16k-label heap/disk probe; rerun with --scale)')
