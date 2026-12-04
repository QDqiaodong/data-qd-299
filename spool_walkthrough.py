#!/usr/bin/env python3
"""Minimal live walkthrough for MetricSpool (two ledgers, one packet stream).

Runs entirely in a temporary directory with the standard library + the local
cardinality module.  It prints short Chinese lines from values returned by the
real calls, showing:

  1. 乱序到达造成的缺包 (gap)；
  2. 目标计数上限拒绝整个包 (count_overflow)，运维轮换修复目标后重试原包；
  3. 回执在入账时已持久化：生产者保存回执后才 release；进程退出重开后
     回执、进度与窗口信用都还在，重投/重放安全。

Run:  python3 -B spool_walkthrough.py
"""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from cardinality import MAX_COUNT, Counter, MetricSpool, SpoolError


def main():
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        edge_path, global_path, spool_path = (
            d / 'edge.db', d / 'global.db', d / 'spool.db')

        # 两个已打开的目标账本：各 2 个槽位。edge 的 stuck 贴近 int64 上限，
        # 用来制造“末笔越界、整包回滚”。
        edge = Counter(edge_path, limit=2)
        edge.observe('ok', 10)
        edge.observe('stuck', MAX_COUNT - 1)
        global_ledger = Counter(global_path, limit=2)
        global_ledger.observe('ok', 20)
        global_ledger.observe('stuck', 30)

        spool = MetricSpool(
            spool_path,
            destinations={'edge': edge, 'global': global_ledger},
            producers=('node-a',), window=2)

        print('== 1. 序号 2 先到：两个目标都只能停在缺包 ==')
        print('put seq2 ->', spool.put('node-a', 2, (('ok', 7),)))
        print('drain edge   ->', spool.drain('edge', 'node-a'))
        print('drain global ->', spool.drain('global', 'node-a'))
        print('相同包重投 ->', spool.put('node-a', 2, (('ok', 7),)))
        try:
            spool.put('node-a', 3, (('ok', 1),))
        except SpoolError as exc:
            print('序号 3 超出窗口 -> SpoolError(%s)' % exc.reason)

        print('\n== 2. 序号 1 到达：edge 末笔越界整包回滚；global 独立投递 ==')
        packet1 = (('ok', 3), ('spill', 4), ('stuck', 2))
        print('put seq1 ->', spool.put('node-a', 1, packet1))
        print('drain edge   ->', spool.drain('edge', 'node-a'))
        snap = edge.snapshot()
        print('edge 回滚后 ok=%d stuck=%d overflow=%d（前两笔也未生效）'
              % (dict(snap.series)['ok'], dict(snap.series)['stuck'],
                 snap.overflow))
        print('drain global ->', spool.drain('global', 'node-a'))
        snap = global_ledger.snapshot()
        print('global 已投递到序号 2：ok=%d stuck=%d overflow=%d'
              % (dict(snap.series)['ok'], dict(snap.series)['stuck'],
                 snap.overflow))

        print('\n== 3. 运维轮换修复 edge，重试原包，双边补齐 ==')
        edge.rotate('stuck', 'stuck-tmp')  # 越界的旧代次退休，腾出槽位
        print('edge rotate(stuck -> stuck-tmp) 后重试 ->',
              spool.drain('edge', 'node-a'))
        snap = edge.snapshot()
        print('edge 最终 ok=%d overflow=%d（ok 含 seq1 +3 与 seq2 +7）'
              % (dict(snap.series)['ok'], snap.overflow))

        print('\n== 4. 取回执、生产者自行保存、模拟进程退出重开 ==')
        receipts = spool.receipt('node-a', 1)
        # 生产者把回执保存到“自己的”持久存储（这里用 JSON 文件模拟）；
        # 只有确认回执落盘后才调用 release 释放缓冲名额。
        (d / 'saved-receipts.json').write_text(json.dumps(
            {name: [[label, gen] for label, gen in pairs]
             for name, pairs in receipts.items()}, ensure_ascii=False))
        print('seq1 回执（label, 实际代次；进 overflow 时代次为 None）：')
        for name, pairs in receipts.items():
            print('  %-7s %s' % (name, pairs))

        # 模拟采集进程退出：丢弃内存句柄，用同一路径重新打开缓冲与目标。
        del spool, edge, global_ledger
        spool2 = MetricSpool(
            spool_path,
            destinations={'edge': Counter(edge_path, 2),
                          'global': Counter(global_path, 2)},
            producers=('node-a',), window=2)
        print('重开后进度 ->', spool2.progress('node-a'))
        print('重开后 seq1 回执与退出前一致 ->',
              spool2.receipt('node-a', 1) == receipts)

        print('\n== 5. 保存回执后释放序号 1，窗口信用恢复，重投安全 ==')
        print('release(node-a, 1) ->', spool2.release('node-a', 1))
        print('重复 release  ->', spool2.release('node-a', 1))
        print('已释放序号 1 重投 ->', spool2.put('node-a', 1, packet1))
        print('序号 3 现在可入队 ->', spool2.put('node-a', 3, (('ok', 1),)))
        print('\n完成。示例目录（临时）：%s' % d)


if __name__ == '__main__':
    main()
