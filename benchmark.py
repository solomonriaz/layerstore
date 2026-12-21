"""Speed, write amplification and what the Bloom filters save. Writes results.json."""

import json
import random
import sqlite3
import tempfile
import time
from pathlib import Path

from layerstore import Run, Store

N, READS = 150_000, 10_000


def timed(work):
    begin = time.perf_counter()
    result = work()
    return time.perf_counter() - begin, result


def reads(db):
    return sum(run.reads for level in db._levels for run in level)


if __name__ == "__main__":
    rng = random.Random(0)
    keys = [b"%016x" % rng.getrandbits(64) for _ in range(N)]
    value = b"v" * 100
    present = rng.sample(keys, READS)
    absent = [b"%016x" % rng.getrandbits(64) for _ in range(READS)]
    with tempfile.TemporaryDirectory() as folder:
        db = Store(Path(folder, "ours"), sync=False)

        def fill():
            for key in keys:
                db[key] = value

        write, _ = timed(fill)
        found, _ = timed(lambda: [db[k] for k in present])
        blocks = reads(db)
        missing, _ = timed(lambda: [k for k in absent if any(r.get(k)[0] for lv in db._levels for r in lv)])  # fmt: skip
        blocks_absent = reads(db) - blocks
        scan, count = timed(lambda: sum(1 for _ in db.items()))
        assert count == N
        user = sum(len(k) + len(value) for k in keys)
        levels = [len(level) for level in db._levels]
        real, Run.may_have = Run.may_have, lambda self, key: True
        before = reads(db)
        for k in absent:
            assert not any(r.get(k)[0] for lv in db._levels for r in lv)
        without = reads(db) - before
        Run.may_have = real
        amplification = db.written / user
        db.close()

        sql = sqlite3.connect(Path(folder, "sqlite"), isolation_level=None)
        sql.execute("pragma synchronous=off")
        sql.execute("pragma journal_mode=wal")
        sql.execute("create table t (k blob primary key, v blob) without rowid")
        put = "insert or replace into t values (?, ?)"
        sql_write, _ = timed(lambda: [sql.execute(put, (k, value)) for k in keys])
        get = "select v from t where k = ?"
        sql_read, _ = timed(lambda: [sql.execute(get, (k,)).fetchone() for k in present])
        sql.close()
    results = {
        "keys": N,
        "files_per_level": levels,
        "writes_per_s": {"layerstore": round(N / write), "sqlite": round(N / sql_write)},
        "reads_per_s": {"layerstore": round(READS / found), "sqlite": round(READS / sql_read)},
        "scanned_per_s": round(N / scan),
        "write_amplification": round(amplification, 1),
        "blocks_per_read": round(blocks / READS, 2),
        "blocks_per_missing_key": {"with filters": round(blocks_absent / READS, 3), "without": round(without / READS, 2)},
        "missing_per_s": round(READS / missing),
    }  # fmt: skip
    print(json.dumps(results, indent=2))
    with open("results.json", "w") as file:
        json.dump(results, file, indent=2)
