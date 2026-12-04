#!/usr/bin/env python3
"""Short live walkthrough for the cross-node MetricArchive.

Prints the actual return values of the acceptance-1 story (gap judgement
before/after the missing worker frame, cross-threshold status flips,
truncated-page rejection, re-paged replay and retention expiry) plus the
acceptance-2 resource measurements (directory growth and tracemalloc peaks).

Only the Python standard library and the local cardinality module are used.

Run:  python3 -B archive_walkthrough.py
"""

import gc
import tempfile
import tracemalloc
from pathlib import Path

from cardinality import ArchiveError, Counter, MetricArchive


def scrape_capture(counter):
    """Drain and acknowledge one real Counter frame; keep its pages."""
    frame_id, overflow = counter.begin_scrape()
    pages = []
    cursor = None
    while True:
        rows, next_after = counter.read_scrape(
            frame_id, after=cursor, limit=64)
        pages.append((rows, next_after))
        if next_after is None:
            break
        cursor = next_after
    counter.ack_scrape(frame_id)
    return frame_id, overflow, pages


def all_rows(pages):
    return [row for page_rows, _ in pages for row in page_rows]


def repage(rows, size=64):
    pages = []
    rows = tuple(rows)
    for i in range(0, len(rows), size):
        chunk = tuple(rows[i:i + size])
        final = i + size >= len(rows)
        pages.append((chunk, None if final else chunk[-1][0]))
    return pages or [((), None)]


def peak_net(call):
    gc.collect()
    tracemalloc.start(25)
    try:
        base, _ = tracemalloc.get_traced_memory()
        result = call()
        _cur, peak = tracemalloc.get_traced_memory()
        return max(0, peak - base), result
    finally:
        tracemalloc.stop()


def demo_gap_and_threshold(tmp):
    print('\n== 1. 真实 Counter 帧：缺口前判定、补帧、跨阈值、淘汰 ==')
    edge_db = Path(tmp) / 'edge.db'
    worker_db = Path(tmp) / 'worker.db'
    arch_path = Path(tmp) / 'archive.db'

    edge = Counter(edge_db, 2)
    worker = Counter(worker_db, 1)
    arch = MetricArchive(arch_path, sources=('edge', 'worker'))

    # edge at ticks 10..13: api 5 -> +3=8 -> rotate out/in (new gen 7)
    # -> +1=8 -> unchanged.
    edge.observe('front', 2)
    edge.observe('api', 5)
    e10 = scrape_capture(edge)
    edge.observe('api', 3)
    edge.rotate('api', 'worker')
    edge.observe('worker', 4)
    edge.rotate('worker', 'api')
    edge.observe('api', 7)
    e11 = scrape_capture(edge)
    edge.observe('api', 1)
    e12 = scrape_capture(edge)
    e13 = scrape_capture(edge)

    # worker api 1, 5, 14, 14 at ticks 10..13; tick 11 is the gap.
    worker.observe('api', 1)
    w10 = scrape_capture(worker)
    worker.observe('api', 4)
    w11 = scrape_capture(worker)
    worker.observe('api', 9)
    w12 = scrape_capture(worker)
    w13 = scrape_capture(worker)

    def feed(source, tick, cap, pages=None):
        fid, ov, captured = cap
        return arch.ingest(source, tick, fid, ov, iter(pages or captured))

    for tick, cap in ((10, e10), (11, e11), (12, e12), (13, e13)):
        print('  ingest edge tick %d -> %s' % (tick, feed('edge', tick, cap)))
    for tick, cap in ((10, w10), (12, w12), (13, w13)):
        print('  ingest worker tick %d (11 缺) -> %s'
              % (tick, feed('worker', tick, cap)))

    status, intervals = arch.check('api', 10, 12, threshold=10, consecutive=2)
    print('  缺口 check(10~12, thr=10, consecutive=2):', status, intervals)
    status, intervals = arch.check('api', 10, 11, threshold=10, consecutive=1)
    print('  虽缺 worker，check(10~11, thr=10, c=1):', status, intervals)
    status, intervals = arch.check('api', 11, 13, threshold=10, consecutive=2)
    print('  13 已确定低于阈值 check(11~13):', status, intervals)

    # Truncated gap frame: a valid non-final page followed by EOF.
    w11_rows = all_rows(w11[2])

    def truncated():
        yield ((w11_rows[0],), w11_rows[0][0])

    try:
        arch.ingest('worker', 11, w11[0], w11[1], truncated())
    except ArchiveError as exc:
        print('  非末页后耗尽 -> ArchiveError(reason=%r)' % exc.reason)
    status, intervals = arch.check('api', 10, 12, threshold=10, consecutive=2)
    print('  拒绝后查询仍是原结果:', status, intervals)

    # Complete late fill, re-paged differently; replay is idempotent.
    fill_pages = repage(w11_rows, 2)
    print('  完整补 worker tick11（换页 size=2）->',
          arch.ingest('worker', 11, w11[0], w11[1], iter(fill_pages)))
    print('  相同帧按原分页重投 ->',
          arch.ingest('worker', 11, w11[0], w11[1], iter(w11[2])))
    print('  相同帧再按 size=1 换页重投 ->',
          arch.ingest('worker', 11, w11[0], w11[1], iter(repage(w11_rows, 1))))

    status, intervals = arch.check('api', 10, 12, threshold=10, consecutive=2)
    print('  补帧后 thr=10 c=2:', status, intervals)
    status, _ = arch.check('api', 10, 12, threshold=11, consecutive=2)
    print('  补帧后 thr=11 c=2:', status, '(11=14 达标, 12=10 低于11 -> clear)')

    print('  advance(74) ->', arch.advance(74))
    for label, kwargs in (
            ('check(10~12)', dict(label='api', start=10, end=12,
                                 threshold=10, consecutive=2)),
            ('ingest tick10', None)):
        try:
            if kwargs is not None:
                arch.check(**kwargs)
            else:
                arch.ingest('edge', 10, 999, 0, iter([((), None)]))
        except ArchiveError as exc:
            print('  推进到 74 后涉及坐标 10 的 %s -> %r' % (label, exc.reason))
    status, intervals = arch.check('api', 11, 12, threshold=10, consecutive=1)
    print('  11~12 仍可查:', status, intervals)


def demo_resource(tmp):
    print('\n== 2. 资源测量：32 坐标 × 4096 活动行（128 字节互异标签）==')
    resdir = Path(tmp) / 'res'
    resdir.mkdir()
    arch = MetricArchive(resdir / 'res.db', sources=('s',))
    n_big = 4095

    def big_label(i):
        prefix = 'r%05d-' % i
        return prefix + 'b' * (128 - len(prefix))

    def frame_rows(t):
        rows = [(i + 1, big_label(i), i + 1, 'active')
                for i in range(n_big)]
        if t <= 15:
            rows.append((4096, 'api', 5, 'active'))
        elif t == 16:
            rows.extend([(4096, 'api', 8, 'retired'),
                         (4097, 'api-mid', 0, 'retired'),
                         (4098, 'api', 7, 'active')])
        else:
            rows.append((4098, 'api', 8, 'active'))
        rows.sort(key=lambda row: row[0])
        return rows

    def dir_bytes():
        return sum(p.stat().st_size
                   for p in resdir.rglob('*') if p.is_file())

    for tick in (1, 2):
        arch.ingest('s', tick, tick, 0, iter(repage(frame_rows(tick))))
    warm = dir_bytes()
    max_growth = 0
    for tick in list(range(3, 16)) + list(range(17, 33)):
        arch.ingest('s', tick, tick, 0, iter(repage(frame_rows(tick))))
        max_growth = max(max_growth, dir_bytes() - warm)

    status, _ = arch.check('api', 15, 17, threshold=1, consecutive=2)
    print('  补 16 前 check(15~17, thr=1, c=2) =', status)

    def fresh_frame16_pages(page_size=64):
        total = n_big + 3
        index = 0
        while index < total:
            page = []
            for _ in range(page_size):
                if index >= total:
                    break
                if index < n_big:
                    i = index
                    page.append((i + 1, big_label(i), i + 1, 'active'))
                elif index == n_big:
                    page.append((4096, 'api', 8, 'retired'))
                elif index == n_big + 1:
                    page.append((4097, 'api-mid', 0, 'retired'))
                else:
                    page.append((4098, 'api', 7, 'active'))
                index += 1
            chunk = tuple(page)
            yield (chunk, None if index >= total else chunk[-1][0])

    ingest_peak, ret = peak_net(lambda: arch.ingest(
        's', 16, 16, 0, fresh_frame16_pages()))
    max_growth = max(max_growth, dir_bytes() - warm)
    query_peak, (status, intervals) = peak_net(
        lambda: arch.check('api', 15, 17, threshold=1, consecutive=2))
    print('  补帧返回 %s；补后判定 %s %s' % (ret, status, intervals))
    print('  预热后每次导入目录字节净增峰值 = %.1f KiB（预算 1024 KiB）'
          % (max_growth / 1024))
    print('  补帧 tracemalloc 堆峰值净增 = %.1f KiB（预算 512 KiB）'
          % (ingest_peak / 1024))
    print('  补后查询 tracemalloc 堆峰值净增 = %.1f KiB（预算 512 KiB）'
          % (query_peak / 1024))
    assert max_growth <= 1 << 20
    assert ingest_peak <= 512 * 1024
    assert query_peak <= 512 * 1024
    assert status == 'breach' and intervals == ((16, 10, ()), (17, 1, ()))


if __name__ == '__main__':
    with tempfile.TemporaryDirectory(prefix='archive-walk-') as tmp:
        demo_gap_and_threshold(tmp)
        demo_resource(tmp)
    print('\narchive walkthrough OK')
