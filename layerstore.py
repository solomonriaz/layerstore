"""A key-value store built as a log-structured merge tree.

Writes go to a log and to a table in memory. A full table is written to disk as a sorted file.
Sorted files are merged in the background of later writes, level by level. Keys and values are bytes.

On disk:
    wal          records of (crc, key length, value length, key, value) since the last flush
    MANIFEST     JSON: the live files of every level, replaced in one step by renaming
    <n>.run      sorted records in blocks, then an index, a Bloom filter and a footer with a crc
"""

from __future__ import annotations

import bisect
import heapq
import json
import os
import struct
import zlib
from collections.abc import Iterable, Iterator
from hashlib import blake2b
from itertools import groupby
from pathlib import Path

_HEAD = struct.Struct("<III")  # crc, key length, value length
_FOOT = struct.Struct("<QQII")  # where the index and the filter start, keys, crc of both
_GONE = 0xFFFFFFFF  # as a value length: the key was deleted
Record = tuple[bytes, bytes | None]


def _encode(key: bytes, value: bytes | None) -> bytes:
    body = (
        struct.pack("<II", len(key), _GONE if value is None else len(value)) + key + (value or b"")
    )
    return struct.pack("<I", zlib.crc32(body)) + body


def _decode(data: bytes, at: int = 0) -> Iterator[tuple[Record, int]]:
    """Records with the position after each. Stops at the first one that is cut off or damaged."""
    while at + _HEAD.size <= len(data):
        crc, klen, vlen = _HEAD.unpack_from(data, at)
        end = at + _HEAD.size + klen + (0 if vlen == _GONE else vlen)
        if end > len(data) or zlib.crc32(data[at + 4 : end]) != crc:
            return
        middle = at + _HEAD.size + klen
        yield (data[at + _HEAD.size : middle], None if vlen == _GONE else data[middle:end]), end
        at = end


def _bits(key: bytes, size: int) -> list[int]:
    """Seven positions in a filter of `size` bits, about 1% false positives at 10 bits a key."""
    a, b = struct.unpack("<QQ", blake2b(key, digest_size=16).digest())
    return [(a + i * b) % size for i in range(7)]


def _sync(path: Path) -> None:
    handle = os.open(path, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


class Run:
    """One sorted file. Only its index and filter stay in memory."""

    BLOCK = 4096

    def __init__(self, path: Path) -> None:
        self.path = path
        self.size = path.stat().st_size
        self.reads = 0
        self._file = open(path, "rb")  # noqa: SIM115  closed in close()
        self._file.seek(max(0, self.size - _FOOT.size))
        foot = self._file.read()
        if len(foot) != _FOOT.size:
            raise ValueError(f"{path.name} is damaged")
        self._end, bloom_at, self.keys, crc = _FOOT.unpack(foot)
        self._file.seek(self._end)
        rest = self._file.read(self.size - _FOOT.size - self._end)
        if zlib.crc32(rest) != crc:
            raise ValueError(f"{path.name} is damaged")
        index = json.loads(rest[: bloom_at - self._end])
        self._starts = [int(at) for at, _ in index]
        self._firsts = [bytes.fromhex(key) for _, key in index]
        self._bloom = rest[bloom_at - self._end :]

    @classmethod
    def write(cls, path: Path, records: Iterable[Record], count: int) -> Run:
        bloom = bytearray(max(8, count * 10 // 8 + 1))
        index, at, block, keys = [], 0, cls.BLOCK, 0
        with open(path, "wb") as file:
            for key, value in records:
                if block >= cls.BLOCK:
                    index.append((at, key.hex()))
                    block = 0
                data = _encode(key, value)
                file.write(data)
                at += len(data)
                block += len(data)
                keys += 1
                for bit in _bits(key, len(bloom) * 8):
                    bloom[bit // 8] |= 1 << bit % 8
            head = json.dumps(index).encode()
            file.write(head + bloom)
            file.write(_FOOT.pack(at, at + len(head), keys, zlib.crc32(head + bytes(bloom))))
            file.flush()
            os.fsync(file.fileno())
        return cls(path)

    def may_have(self, key: bytes) -> bool:
        return all(self._bloom[b // 8] >> b % 8 & 1 for b in _bits(key, len(self._bloom) * 8))

    def get(self, key: bytes) -> tuple[bool, bytes | None]:
        at = bisect.bisect_right(self._firsts, key) - 1
        if at < 0 or not self.may_have(key):
            return False, None
        for found, value in self._block(at):
            if found == key:
                return True, value
        return False, None

    def _block(self, number: int) -> Iterator[Record]:
        start = self._starts[number]
        end = self._starts[number + 1] if number + 1 < len(self._starts) else self._end
        self._file.seek(start)
        data = self._file.read(end - start)
        self.reads += 1
        last = 0
        for record, last in _decode(data):
            yield record
        if last != len(data):
            raise ValueError(f"{self.path.name} is damaged")

    def scan(self, start: bytes = b"") -> Iterator[Record]:
        for number in range(
            max(0, bisect.bisect_right(self._firsts, start) - 1), len(self._starts)
        ):
            for record in self._block(number):
                if record[0] >= start:
                    yield record

    def close(self) -> None:
        self._file.close()


def _merge(sources: list[Iterator[Record]]) -> Iterator[Record]:
    """Sorted records from several sources. For equal keys the first source wins."""

    def tagged(age: int, source: Iterator[Record]) -> Iterator[tuple[bytes, int, bytes | None]]:
        return ((key, age, value) for key, value in source)

    merged = heapq.merge(*(tagged(i, s) for i, s in enumerate(sources)), key=lambda r: r[:2])
    for key, same in groupby(merged, key=lambda r: r[0]):
        yield key, next(same)[2]


class Store:
    """
    with Store("folder") as db:
        db[b"key"] = b"value"
    """

    def __init__(self, folder: str | Path, memory: int = 1 << 20, fanout: int = 8, sync: bool = True) -> None:  # fmt: skip
        self.folder, self.memory, self.fanout, self.sync = Path(folder), memory, fanout, sync
        self.folder.mkdir(parents=True, exist_ok=True)
        self.written = 0  # bytes written to sorted files, to measure write amplification
        self._table: dict[bytes, bytes | None] = {}
        self._used = 0
        manifest = self.folder / "MANIFEST"
        state = json.loads(manifest.read_text()) if manifest.exists() else {"next": 1, "levels": []}
        self._next = state["next"]
        # Level 0 holds flushed tables, newest first. Every deeper level is one sorted run.
        self._levels = [[Run(self.folder / name) for name in level] for level in state["levels"]]
        live = {name for level in state["levels"] for name in level}
        for stray in self.folder.glob("*.run"):  # left by a crash in the middle of a flush
            if stray.name not in live:
                stray.unlink()
        self._recover()

    def _recover(self) -> None:
        path = self.folder / "wal"
        data = path.read_bytes() if path.exists() else b""
        end = 0
        for (key, value), end in _decode(data):
            self._remember(key, value)
        self._wal = open(path, "ab")  # noqa: SIM115
        self._wal.truncate(end)  # a record that was cut off must not hide later ones
        if self.sync:  # a new log can vanish in a power cut until its folder is synced too
            _sync(self.folder)
            _sync(self.folder.parent)

    def __enter__(self) -> Store:  # noqa: PYI034  Self needs Python 3.11
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._wal.close()
        for level in self._levels:
            for run in level:
                run.close()

    def __setitem__(self, key: bytes, value: bytes) -> None:
        if not isinstance(value, bytes):
            raise TypeError("values must be bytes")
        self._write(key, value)

    def __delitem__(self, key: bytes) -> None:
        self._write(key, None)

    def __getitem__(self, key: bytes) -> bytes:
        found, value = (True, self._table[key]) if key in self._table else (False, None)
        if not found:
            for run in (run for level in self._levels for run in level):
                found, value = run.get(key)
                if found:
                    break
        if value is None:
            raise KeyError(key)
        return value

    def items(self, start: bytes = b"") -> Iterator[tuple[bytes, bytes]]:
        """All pairs in the order of their keys. Do not write while reading them."""
        table = iter(sorted((k, v) for k, v in self._table.items() if k >= start))
        runs = [run.scan(start) for level in self._levels for run in level]
        return ((k, v) for k, v in _merge([table, *runs]) if v is not None)

    def _remember(self, key: bytes, value: bytes | None) -> None:
        self._table[key] = value
        self._used += len(key) + len(value or b"") + _HEAD.size

    def _write(self, key: bytes, value: bytes | None) -> None:
        if not isinstance(key, bytes):
            raise TypeError("keys must be bytes")
        self._wal.write(_encode(key, value))
        self._wal.flush()
        if self.sync:
            os.fsync(self._wal.fileno())
        self._remember(key, value)
        if self._used >= self.memory:
            self.flush()

    def flush(self) -> None:
        if not self._table:
            return
        run = self._save(sorted(self._table.items()), len(self._table))
        self._levels = [[run, *(self._levels[0] if self._levels else [])], *self._levels[1:]]
        old = self._compact()
        self._commit()
        # Everything in the log is in the manifest now. If a crash comes first, the log is
        # replayed on top of the same data, which changes nothing.
        self._wal.truncate(0)
        if self.sync:
            os.fsync(self._wal.fileno())
        self._table, self._used = {}, 0
        for run in old:
            run.close()
            run.path.unlink()

    def _save(self, records: Iterable[Record], count: int) -> Run:
        run = Run.write(self.folder / f"{self._next}.run", records, count)
        self._next += 1
        self.written += run.size
        return run

    def _compact(self) -> list[Run]:
        """Merges every level that is too big into the next one."""
        old: list[Run] = []
        level = 0
        while level < len(self._levels):
            runs = self._levels[level]
            limit = self.memory * self.fanout**level
            full = len(runs) >= 4 if level == 0 else sum(r.size for r in runs) > limit
            if full:
                below = self._levels[level + 1] if level + 1 < len(self._levels) else []
                sources = [*runs, *below]
                records = _merge([run.scan() for run in sources])
                if level + 2 >= len(self._levels):  # nothing older is left for a deletion to hide
                    records = (r for r in records if r[1] is not None)
                merged = self._save(records, sum(run.keys for run in sources))
                self._levels[level : level + 2] = [[], [merged] if merged.keys else []]
                old += [*sources, *([] if merged.keys else [merged])]
            level += 1
        return old

    def _commit(self) -> None:
        names = [[run.path.name for run in level] for level in self._levels]
        new = self.folder / "MANIFEST.new"
        new.write_text(json.dumps({"next": self._next, "levels": names}))
        _sync(new)
        _sync(self.folder)  # the new files must be there before the manifest names them
        os.replace(new, self.folder / "MANIFEST")
        _sync(self.folder)
