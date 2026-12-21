# layerstore

[![tests](https://github.com/solomonriaz/layerstore/actions/workflows/tests.yml/badge.svg)](https://github.com/solomonriaz/layerstore/actions/workflows/tests.yml)

A key-value store that keeps its data in sorted files on disk, in about 300 lines of Python with no dependencies. The tests kill it at every single disk operation of a workload and open it again. It always comes back with every confirmed write. Bloom filters cut the disk reads for a missing key from 3 blocks to 0.025.

```python
from layerstore import Store

with Store("data") as db:
    db[b"city"] = b"Hangzhou"
    del db[b"old"]
    for key, value in db.items(start=b"c"):
        print(key, value)
```

## Inspired by Alibaba Cloud

Alibaba built [X-Engine](https://doi.org/10.1145/3299869.3314041), a storage engine for its online shops that keeps data in layers of sorted files and merges them in the background. This structure is called a log-structured merge tree. I wanted to build a small one and make sure it survives crashes.

This is an independent project. It is not affiliated with Alibaba, and it does not use X-Engine's code or its more advanced ideas.

## How it works

- A write goes to a log file first and then to a table in memory.
- A full table becomes a sorted file. Four of these are merged into one file on the next level, and a level that grows too large is merged into the one below.
- A file has 4 KB blocks, an index that says where each block starts, and a Bloom filter that knows most missing keys without touching the disk. Every block has a checksum.
- The list of files that count is one small file. It is replaced in a single step, so a crash leaves either the old list or the new one.

## Results

From `results.json`, written by `python benchmark.py`. 150,000 keys with 100-byte values on an Apple laptop, in one process, without waiting for the disk after each write.

| | layerstore | SQLite |
|---|---|---|
| Writes per second | 35,275 | 32,149 |
| Reads per second | 27,401 | 50,405 |

| | |
|---|---|
| Bytes written to disk per byte stored | 4.1 |
| Blocks read to find a key | 1.0 |
| Blocks read to learn that a key is missing | 0.025 (3.0 without filters) |

SQLite is faster at reading. It is written in C and does a lot more, so the comparison only shows that the numbers are in a normal range.

## What the crash tests do

- They stop the store at every sync, rename and delete of three workloads, throw away a random part of what was not synced, and open it again. The content must be exactly what was confirmed, with or without the one write that was under way.
- They cut the log at every byte. The store must open with a state it really had at some point.
- They flip single bits in a sorted file. The store must report the damage and never return wrong data.
- They compare 30,000 random operations with a Python dictionary, with restarts in between.

## Run it

```
git clone https://github.com/solomonriaz/layerstore
cd layerstore
pip install -e ".[dev]"
pytest
python benchmark.py
```

## Limitations

- One thread, and merging happens during a write, so some writes are much slower than others.
- No transactions and no snapshots.
- The crash tests simulate crashes. I did not pull the plug on a real machine. On macOS, `fsync` does not force the drive to empty its own cache.

## License

MIT, for the code in this repository.
