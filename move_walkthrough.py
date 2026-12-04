#!/usr/bin/env python3
"""Live acceptance walkthrough for RoutedCounter namespace migration.

Runs the task's acceptance scenario entirely against real SQLite ledgers via
the public entry points and prints the actual values:

  1. west (quota 4) with api/a=5, api/b=2, node/health=10 plus a rotated
     node/old retirement @3 and a zero active label; east (quota 3) with
     ops/used=11.  Old frames are frozen and overflow windows opened before
     the api -> east move.
  2. A FORKED independent process prepares exactly the first UTF-8-ordered
     item (api/a) with limit=1 and is force-killed; reopening shows only
     api/a prepared, finish is refused (not_ready).
  3. api/a +7 returns (west, original generation 1); with the source ledger
     and the router database physically renamed away, the target Counter
     alone still previews (source gen 1, count 12); an int64-ceiling
     increment is rejected without changing preview or count.
  4. Whole-batch reservation blocks ops/new (+13 -> east overflow) while
     ops/used keeps +2; node/new +4 and unselected api/new +6 land in west
     overflow; node/health +1 accumulates.  Frozen frames are paged and acked
     (old values + node/old retired detail) and both diagnostic windows
     report the exact received overflow weights (west 10, east 13).
  5. The same half-way state is copied into two branch directories:
       - switch: prepare api/b, finish; independent Counters show api/a=12
         and api/b=2 only on east under fresh generations, totals 24+40=64,
         retired 3 stays west; each ledger skips one frame id (1 -> 3), so
         MetricArchive reports the cross-boundary interval missing both
         sources; post-switch writes land on east gen 2 / west gen 3.
       - cancel: cancel, api/a +1 -> west gen 1 count 13, final step returns
         None and clears the preview/releases the hold; ops/new +3 now slots
         into east as a new generation while the old 13 stays overflow; west
         frames pair consecutively (1 -> 2) and MetricArchive gives api/a
         known delta 8.
  6. A small fixture with one target empty slot proves a rejected whole-batch
     reservation (no_capacity) leaves that slot for a normal observation.

Run:  python3 -B move_walkthrough.py
Only the Python standard library and the local cardinality module are used.
"""

import multiprocessing as mp
import os
import shutil
import tempfile
from pathlib import Path

from cardinality import (
    MAX_COUNT,
    Counter,
    MetricArchive,
    MoveError,
    RoutedCounter,
)

INITIAL_ROUTES = {'api': 'west', 'node': 'west', 'ops': 'east'}
WEST_LIMIT = 4
EAST_LIMIT = 3


def drain(counter, frame_id, page_size=64):
    pages = []
    cursor = None
    while True:
        rows, next_after = counter.read_scrape(
            frame_id, after=cursor, limit=page_size)
        pages.append((rows, next_after))
        if next_after is None:
            return pages
        cursor = next_after


def rows_of(pages):
    return [row for page_rows, _cursor in pages for row in page_rows]


def hr(title):
    print('\n' + '=' * 78)
    print(title)
    print('=' * 78)


def build_shared_world(d):
    d = Path(d)
    west_path = d / 'west.db'
    east_path = d / 'east.db'
    router_path = d / 'router.db'

    west = Counter(west_path, WEST_LIMIT)
    west.observe('api/a', 5)
    west.observe('api/b', 2)
    west.observe('node/health', 10)
    west.observe('node/old', 3)
    west.rotate('node/old', 'node/zero')  # node/old retires @3; node/zero=0

    east = Counter(east_path, EAST_LIMIT)
    east.observe('ops/used', 11)

    router = RoutedCounter(
        router_path,
        shards={'west': west, 'east': east},
        routes=dict(INITIAL_ROUTES))

    west_fid, west_ov = router.begin_scrape('west')
    east_fid, east_ov = router.begin_scrape('east')
    west_pages = drain(west, west_fid)
    east_pages = drain(east, east_fid)

    west.open_overflow_window(1, capacity=8)
    east.open_overflow_window(1, capacity=8)

    return {
        'd': d, 'west_path': west_path, 'east_path': east_path,
        'router_path': router_path, 'west': west, 'east': east,
        'router': router, 'west_fid': west_fid, 'west_ov': west_ov,
        'west_pages': west_pages, 'east_fid': east_fid,
        'east_ov': east_ov, 'east_pages': east_pages,
    }


def prepare_one_worker(router_path, west_path, east_path, move_id,
                       queue, hold):
    """Fork child: reopen the router in a fresh process, prepare one item."""
    try:
        west = Counter(west_path, WEST_LIMIT)
        east = Counter(east_path, EAST_LIMIT)
        router = RoutedCounter(
            router_path, shards={'west': west, 'east': east},
            routes=dict(INITIAL_ROUTES))
        status = router.step_move(move_id, 1)
        queue.put(('prepared', status, east.preview_move(move_id, 'api/a')))
        hold.wait(120)
    except BaseException as exc:  # surface any child failure to the parent
        queue.put(('error', repr(exc)))
        raise


def run_switch_branch(branch_dir, move_id, world):
    hr('分支 A：切换（switch）—— 准备 api/b 后发布路由，归档见跨边界缺口')
    d = Path(branch_dir)
    west = Counter(d / 'west.db', WEST_LIMIT)
    east = Counter(d / 'east.db', EAST_LIMIT)
    router = RoutedCounter(
        d / 'router.db', shards={'west': west, 'east': east},
        routes=dict(INITIAL_ROUTES))

    print('重开半途状态 move_status =', router.move_status())
    print('继续准备 api/b：step_move(move_id, 32) ->',
          router.step_move(move_id, 32))
    print('api/b 目标预览 =', east.preview_move(move_id, 'api/b'))
    print('发布前 router.owner("api") =', router.owner('api'))

    published = router.finish_move(move_id)
    print('finish_move 返回发布分片 =', published)
    print('发布后 router.owner("api") =', router.owner('api'),
          ' move_status =', router.move_status())

    west_ind = Counter(d / 'west.db', WEST_LIMIT)
    east_ind = Counter(d / 'east.db', EAST_LIMIT)
    ws, es = west_ind.snapshot(), east_ind.snapshot()
    print('\n独立 Counter 打开 west：', ws)
    print('独立 Counter 打开 east：', es)
    w_series, e_series = dict(ws.series), dict(es.series)
    assert 'api/a' not in w_series and 'api/b' not in w_series
    assert e_series['api/a'] == 12 and e_series['api/b'] == 2
    assert ws.retired == 3 and es.retired == 0
    print('两个快照总和 = west.total %d + east.total %d = %d（验收要求 64）'
          % (ws.total, es.total, ws.total + es.total))
    print('退役累计 3 只在 west：west.retired=%d east.retired=%d'
          % (ws.retired, es.retired))
    assert ws.total + es.total == 64

    wf2, wov2 = router.begin_scrape('west')
    ef2, eov2 = router.begin_scrape('east')
    print('\n切换后开新帧：west frame_id=%d（旧 %d，跳过 1 个 id）；'
          'east frame_id=%d（旧 %d，跳过 1 个 id）'
          % (wf2, world['west_fid'], ef2, world['east_fid']))
    assert wf2 == world['west_fid'] + 2 and ef2 == world['east_fid'] + 2
    w_new_pages = drain(west, wf2)
    e_new_pages = drain(east, ef2)
    print('west 新帧行：', rows_of(w_new_pages))
    print('east 新帧行：', rows_of(e_new_pages))
    e_row = {label: (gen, count)
             for gen, label, count, _state in rows_of(e_new_pages)}
    print('east 上 api/a 新代次 = %s，api/b 新代次 = %s（源代次分别为 1、2，'
          '未借用源身份）' % (e_row['api/a'][0], e_row['api/b'][0]))
    assert e_row['api/a'] == (2, 12) and e_row['api/b'] == (3, 2)

    archive = MetricArchive(d / 'archive.db', sources=('west', 'east'))
    archive.ingest('west', 1, world['west_fid'], world['west_ov'],
                   iter(world['west_pages']))
    archive.ingest('east', 1, world['east_fid'], world['east_ov'],
                   iter(world['east_pages']))
    archive.ingest('west', 2, wf2, wov2, iter(w_new_pages))
    archive.ingest('east', 2, ef2, eov2, iter(e_new_pages))
    status, intervals = archive.check('api/a', 1, 2, threshold=1,
                                      consecutive=1)
    print('\nMetricArchive.check("api/a", 1, 2, threshold=1) ->',
          status, intervals)
    print('跨搬迁边界两来源帧 id 均不相邻（1 -> 3），区间证据不足：'
          'missing=(\'east\', \'west\')')
    assert intervals == ((2, 0, ('east', 'west')),) and status == 'unknown'

    print('\n切换后再写 api/a +1 ->', router.observe('api/a', 1),
          '（真实写入 east 新代次 2）')
    print('west 继续收 node/health +1 ->', router.observe('node/health', 1))
    print('east api/a =',
          dict(Counter(d / 'east.db', EAST_LIMIT).snapshot().series)['api/a'])
    print('west node/health =',
          dict(Counter(d / 'west.db', WEST_LIMIT).snapshot().series)
          ['node/health'])


def run_cancel_branch(branch_dir, move_id, world):
    hr('分支 B：撤销（cancel）—— 原代次/计数保留，预览清除，预留释放')
    d = Path(branch_dir)
    west = Counter(d / 'west.db', WEST_LIMIT)
    east = Counter(d / 'east.db', EAST_LIMIT)
    router = RoutedCounter(
        d / 'router.db', shards={'west': west, 'east': east},
        routes=dict(INITIAL_ROUTES))

    print('cancel_move ->', router.cancel_move(move_id))
    print('重复 cancel_move ->', router.cancel_move(move_id),
          '（同一进度）')
    print('撤销后向已准备的 api/a 加 1 ->',
          router.observe('api/a', 1), '（仍返回 west 和原代次 1）')
    print('最后一步前目标预览 api/a =',
          east.preview_move(move_id, 'api/a'), '（随观测更新到 13）')

    last = router.step_move(move_id)
    print('撤销最后一步 step_move ->', last, '（None 表示搬迁已结束）')
    print('move_status =', router.move_status())
    print('预览清除：api/a =', east.preview_move(move_id, 'api/a'),
          ' api/b =', east.preview_move(move_id, 'api/b'))
    assert last is None and router.move_status() is None

    ws, es = west.snapshot(), east.snapshot()
    w_series, e_series = dict(ws.series), dict(es.series)
    print('\nwest snapshot：', ws)
    print('east snapshot：', es)
    assert w_series['api/a'] == 13 and w_series['api/b'] == 2
    assert 'api/a' not in e_series and 'api/b' not in e_series
    assert es.overflow == 13 and e_series['ops/used'] == 13
    with west._db() as db:
        gen_a = db.execute(
            'SELECT generation FROM counters WHERE label=?',
            ('api/a',)).fetchone()[0]
    print('west 上 api/a 原代次 =', gen_a, ' 累计 =', w_series['api/a'])
    assert gen_a == 1

    print('\n预留已释放：先前只能写 overflow 的 ops/new 现在 +3 ->',
          router.observe('ops/new', 3), '（从新增量 3 开始，新 east 代次 2）')
    es2 = east.snapshot()
    print('east snapshot 之后：', es2)
    print('ops/new 入槽值 =', dict(es2.series)['ops/new'],
          '；先前的 13 仍在 overflow =', es2.overflow)
    assert dict(es2.series)['ops/new'] == 3 and es2.overflow == 13

    wf2, wov2 = router.begin_scrape('west')
    ef2, eov2 = router.begin_scrape('east')
    print('\n撤销不留帧断点：west 新帧 id=%d（旧 %d，连续）；'
          'east 新帧 id=%d（旧 %d）'
          % (wf2, world['west_fid'], ef2, world['east_fid']))
    assert wf2 == world['west_fid'] + 1 and ef2 == world['east_fid'] + 1
    w_new_pages = drain(west, wf2)
    e_new_pages = drain(east, ef2)
    print('west 新帧行：', rows_of(w_new_pages))

    archive = MetricArchive(d / 'archive.db', sources=('west', 'east'))
    archive.ingest('west', 1, world['west_fid'], world['west_ov'],
                   iter(world['west_pages']))
    archive.ingest('east', 1, world['east_fid'], world['east_ov'],
                   iter(world['east_pages']))
    archive.ingest('west', 2, wf2, wov2, iter(w_new_pages))
    archive.ingest('east', 2, ef2, eov2, iter(e_new_pages))
    status8, intervals8 = archive.check('api/a', 1, 2, threshold=8,
                                        consecutive=1)
    status9, intervals9 = archive.check('api/a', 1, 2, threshold=9,
                                       consecutive=1)
    print('\nMetricArchive.check("api/a", 1, 2, threshold=8) ->',
          status8, intervals8)
    print('MetricArchive.check("api/a", 1, 2, threshold=9) ->',
          status9, intervals9)
    print('west 旧帧(5) -> 新帧(13) 物理帧 id 连续，api/a 可知增量 = 8')
    assert intervals8 == ((2, 8, ()),) and status8 == 'breach'
    assert intervals9[0][1] == 8 and status9 == 'clear'


def run_small_fixture(d):
    hr('附加小夹具：目标只有一个空槽，整批预留被拒后空槽仍给正常观测')
    sd = Path(d) / 'small'
    sd.mkdir()
    source = Counter(sd / 'src.db', 3)
    source.observe('mv/a', 1)
    source.observe('mv/b', 2)           # 整批 2 个标签
    destination = Counter(sd / 'dst.db', 2)
    destination.observe('keep/x', 7)    # 仅 1 个活动标签 -> 只有 1 个空槽
    router = RoutedCounter(
        sd / 'r.db', shards={'src': source, 'dst': destination},
        routes={'mv': 'src', 'keep': 'dst'})
    try:
        router.begin_move('mv', 'dst')
    except MoveError as exc:
        print('begin_move(mv -> dst) -> MoveError(reason=%r)' % exc.reason)
    assert router.move_status() is None
    print('被拒后 move_status = None；owner("mv") =', router.owner('mv'))
    print("正常观测 keep/new +5 ->", router.observe('keep/new', 5))
    print('目标 dst snapshot =', destination.snapshot())
    assert dict(destination.snapshot().series) == {
        'keep/x': 7, 'keep/new': 5}
    assert destination.snapshot().overflow == 0


def main():
    tmp = tempfile.mkdtemp(prefix='routed-move-walk-')
    d = Path(tmp)
    print('RoutedCounter 搬迁验收演示；工作目录（保留供检查）：', d)

    hr('阶段 1：真实夹具与冻结旧帧 / 诊断窗口')
    world = build_shared_world(d)
    west, east, router = world['west'], world['east'], world['router']
    print('west 初始 snapshot：', west.snapshot())
    print('east 初始 snapshot：', east.snapshot())
    print('旧冻结帧 id：west=%d（overflow=%d） east=%d（overflow=%d）'
          % (world['west_fid'], world['west_ov'],
             world['east_fid'], world['east_ov']))

    move_id = router.begin_move('api', 'east')
    print('\nbegin_move("api", "east") -> move_id =', move_id)
    print('move_status =', router.move_status())
    try:
        router.begin_scrape('west')
    except MoveError as exc:
        print('搬迁在途 router.begin_scrape("west") -> MoveError(%r)'
              % exc.reason)

    hr('阶段 2：独立进程 limit=1 准备第一项后强制退出，重开续做核对')
    ctx = mp.get_context('fork')
    hold = ctx.Event()
    queue = ctx.Queue()
    child = ctx.Process(
        target=prepare_one_worker,
        args=(str(world['router_path']), str(world['west_path']),
              str(world['east_path']), move_id, queue, hold))
    child.start()
    message = queue.get(timeout=30)
    print('子进程回报：', message)
    assert message[0] == 'prepared'
    child.kill()
    child.join(15)
    print('父进程强制退出子进程；exitcode =', child.exitcode,
          '（-9 = SIGKILL，进度已在 SQLite 持久化）')
    queue.close()

    west = Counter(world['west_path'], WEST_LIMIT)
    east = Counter(world['east_path'], EAST_LIMIT)
    router = RoutedCounter(
        world['router_path'], shards={'west': west, 'east': east},
        routes=dict(INITIAL_ROUTES))
    print('重开后 move_status =', router.move_status())
    print('目标预览（仍只开 east 句柄）：api/a =',
          east.preview_move(move_id, 'api/a'),
          ' api/b =', east.preview_move(move_id, 'api/b'))
    assert router.move_status() == (move_id, 'preparing', 1, 2)
    assert east.preview_move(move_id, 'api/a') == (1, 5)
    assert east.preview_move(move_id, 'api/b') is None
    try:
        router.finish_move(move_id)
    except MoveError as exc:
        print('未齐时 finish_move -> MoveError(%r)' % exc.reason)
        assert exc.reason == 'not_ready'

    hr('阶段 3：切换前累计核对、独立预览随观测更新、越界拒绝')
    print("router.observe('api/a', 7) ->", router.observe('api/a', 7),
          '（返回当前公布分片 west 与原代次 1）')

    hidden_west = d / 'west.db.hidden'
    hidden_router = d / 'router.db.hidden'
    os.rename(world['west_path'], hidden_west)
    os.rename(world['router_path'], hidden_router)
    try:
        preview_only = Counter(world['east_path'], EAST_LIMIT)
        print('暂时隐藏 west.db 与 router.db，仅凭目标库 east 的预览：'
              'api/a =', preview_only.preview_move(move_id, 'api/a'),
              ' api/b =', preview_only.preview_move(move_id, 'api/b'))
        assert preview_only.preview_move(move_id, 'api/a') == (1, 12)
        assert preview_only.preview_move(move_id, 'api/b') is None
    finally:
        os.rename(hidden_west, world['west_path'])
        os.rename(hidden_router, world['router_path'])

    try:
        router.observe('api/a', MAX_COUNT)
    except OverflowError:
        print("向 api/a 加 MAX_COUNT（12+%d 越界）-> OverflowError；"
              '预览仍为 %s，west 累计 api/a = %d'
              % (MAX_COUNT, east.preview_move(move_id, 'api/a'),
                 dict(west.snapshot().series)['api/a']))
    assert east.preview_move(move_id, 'api/a') == (1, 12)
    assert dict(west.snapshot().series)['api/a'] == 12

    hr('阶段 4：预留与在途写入的真实去向；旧帧核对与诊断权重')
    print("observe('ops/new', 13) ->", router.observe('ops/new', 13),
          '；east overflow =', east.snapshot().overflow,
          '（整批 2 槽预留生效，未准备的 api/b 也占预留）')
    print("observe('ops/used', 2) ->", router.observe('ops/used', 2),
          '；ops/used =', dict(east.snapshot().series)['ops/used'],
          '（已有标签照常累加）')
    print("observe('node/new', 4) ->", router.observe('node/new', 4),
          '（west 槽满 -> overflow）')
    print("observe('api/new', 6) ->", router.observe('api/new', 6),
          '（搬迁命名空间内未选中标签 -> 只能写 west overflow）')
    print("observe('node/health', 1) ->",
          router.observe('node/health', 1),
          '；node/health =',
          dict(west.snapshot().series)['node/health'],
          '；west overflow =', west.snapshot().overflow)
    assert east.snapshot().overflow == 13
    assert west.snapshot().overflow == 10
    assert dict(east.snapshot().series)['ops/used'] == 13
    assert dict(west.snapshot().series)['node/health'] == 11

    print('\n分页读取冻结的 west 旧帧（generation, label, count, state）：')
    for row in rows_of(world['west_pages']):
        print('   ', row)
    print('分页读取冻结的 east 旧帧：', rows_of(world['east_pages']))
    print('确认 west 旧帧 ack ->', west.ack_scrape(world['west_fid']))
    print('确认 east 旧帧 ack ->', east.ack_scrape(world['east_fid']))
    west_report = west.close_overflow_window(1)
    east_report = east.close_overflow_window(1)
    print('west 诊断窗口最终实际收到 overflow 权重 =', west_report['weight'],
          '；明细下界 =', {k: v[0] for k, v in west_report['bounds'].items()})
    print('east 诊断窗口最终实际收到 overflow 权重 =', east_report['weight'],
          '；明细下界 =', {k: v[0] for k, v in east_report['bounds'].items()})
    assert west_report['weight'] == 10 and east_report['weight'] == 13

    # Branch from the SAME persisted half-way state by copying the three
    # ordinary files into two independent branch directories.
    switch_dir = d / 'switch'
    cancel_dir = d / 'cancel'
    switch_dir.mkdir()
    cancel_dir.mkdir()
    for name in ('west.db', 'east.db', 'router.db'):
        shutil.copy2(d / name, switch_dir / name)
        shutil.copy2(d / name, cancel_dir / name)

    run_switch_branch(switch_dir, move_id, world)
    run_cancel_branch(cancel_dir, move_id, world)
    run_small_fixture(d)

    hr('全部验收场景通过')
    print('工作目录保留在：', d)
    print('可重复运行：python3 -B move_walkthrough.py')


if __name__ == '__main__':
    main()
