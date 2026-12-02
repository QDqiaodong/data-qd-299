from pathlib import Path
from tempfile import TemporaryDirectory

from cardinality import Counter, Snapshot


def exercise(path):
    metrics = Counter(path, 2)
    for label, count in (('api', 2), ('worker', 3), ('other-a', 4), ('other-b', 5)):
        metrics.observe(label, count)
    metrics = Counter(path, 2)
    assert metrics.observe('api', 7) == 'api'
    assert metrics.observe('other-a', 1) is None
    return metrics.snapshot()


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        snapshot = exercise(Path(tmp) / 'metrics.db')
        assert snapshot == Snapshot((('api', 9), ('worker', 3)), 10) and snapshot.total == 22
        print('tracked=api:9,worker:3 overflow=10 total=22 explicit_series=2')
