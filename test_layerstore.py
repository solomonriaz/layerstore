import os
import random
import shutil
import stat

import pytest

import layerstore
from layerstore import Store


class Crash(Exception):
    pass


def work(seed, length):
    """Random writes on few keys, so that updates and deletions meet older versions on disk."""
    rng = random.Random(seed)
    for _ in range(length):
        key = b"key%03d" % rng.randrange(60)
        yield key, None if rng.random() < 0.25 else rng.randbytes(rng.randrange(40))


def apply(db, key, value):
    if value is None:
        del db[key]
    else:
        db[key] = value


@pytest.mark.parametrize("seed", range(20))
def test_it_behaves_like_a_dictionary(tmp_path, seed):
    model, rng = {}, random.Random(seed)
    db = Store(tmp_path, memory=600, fanout=3, sync=False)
    for key, value in work(seed, 1500):
        apply(db, key, value)
        model[key] = value
        if rng.random() < 0.01:
            db.close()
            db = Store(tmp_path, memory=600, fanout=3, sync=False)
        if rng.random() < 0.05:
            start = b"key%03d" % rng.randrange(60)
            alive = {k: v for k, v in model.items() if v is not None}
            assert list(db.items(start)) == sorted((k, v) for k, v in alive.items() if k >= start)
        probe = b"key%03d" % rng.randrange(60)
        if model.get(probe) is None:
            with pytest.raises(KeyError):
                db[probe]
        else:
            assert db[probe] == model[probe]
    assert len(db._levels) > 2
    db.close()


def crash_at(folder, monkeypatch, point, seed):
    """Runs a workload that dies at the given disk operation. Returns what was confirmed, and the
    write under way. Bytes that were not synced yet may be lost, any number of them."""
    calls, synced, wal = 0, 0, folder / "wal"

    def guard(real, name):
        def call(*args, **kwargs):
            nonlocal calls, synced
            calls += 1
            if calls == point:
                raise Crash(name)
            result = real(*args, **kwargs)
            if name == "fsync" and wal.exists():
                synced = wal.stat().st_size
            return result

        return call

    done, doing = {}, None
    with monkeypatch.context() as patch:
        patch.setattr(layerstore.os, "fsync", guard(os.fsync, "fsync"))
        patch.setattr(layerstore.os, "replace", guard(os.replace, "replace"))
        patch.setattr(layerstore.Path, "unlink", guard(layerstore.Path.unlink, "unlink"))
        try:
            db = Store(folder, memory=400, fanout=2)
            for key, value in work(seed, 90):
                doing = (key, value)
                apply(db, key, value)
                done[key] = value
            return done, None, calls
        except Crash:
            pass
    size = wal.stat().st_size if wal.exists() else 0
    if size > synced:
        os.truncate(wal, random.Random(point).randint(synced, size))
    return done, doing, calls


@pytest.mark.parametrize("seed", range(3))
def test_a_crash_at_every_disk_operation(tmp_path, monkeypatch, seed):
    _, _, total = crash_at(tmp_path / "whole", monkeypatch, -1, seed)
    assert total > 100
    for point in range(1, total + 1):
        folder = tmp_path / str(point)
        done, doing, _ = crash_at(folder, monkeypatch, point, seed)
        with Store(folder, memory=400, fanout=2) as db:
            found = dict(db.items())
            before = {k: v for k, v in done.items() if v is not None}
            after = {
                k: v for k, v in {**done, **dict([doing] if doing else [])}.items() if v is not None
            }
            assert found in (before, after), point
            assert {p.name for p in folder.glob("*.run")} == {r.path.name for lv in db._levels for r in lv}  # fmt: skip
            db[b"still"] = b"works"
        shutil.rmtree(folder)


def test_a_log_cut_at_any_byte_gives_back_a_prefix(tmp_path):
    states, model = [{}], {}
    with Store(tmp_path / "a") as db:
        for key, value in work(3, 25):
            apply(db, key, value)
            model[key] = value
            states.append({k: v for k, v in model.items() if v is not None})
    log = (tmp_path / "a" / "wal").read_bytes()
    reached = set()
    for end in range(len(log) + 1):
        folder = tmp_path / "b"
        folder.mkdir()
        (folder / "wal").write_bytes(log[:end])
        with Store(folder) as db:
            found = dict(db.items())
            assert found in states
            reached.add(len(found))
            db[b"new"] = b"1"
        with Store(folder) as db:
            assert dict(db.items()) == found | {b"new": b"1"}
        shutil.rmtree(folder)
    assert found == states[-1]


def test_damage_in_a_sorted_file_is_noticed(tmp_path):
    with Store(tmp_path) as db:
        for i in range(500):
            db[b"%04d" % i] = b"x" * 30
        db.flush()
    (path,) = tmp_path.glob("*.run")
    data = bytearray(path.read_bytes())
    for at in (100, len(data) - 200, len(data) - 3):
        broken = bytearray(data)
        broken[at] ^= 1
        path.write_bytes(broken)
        with pytest.raises(ValueError, match="damaged"), Store(tmp_path) as db:
            list(db.items())


def test_wrong_types(tmp_path):
    with Store(tmp_path) as db:
        with pytest.raises(TypeError):
            db["text"] = b"1"
        with pytest.raises(TypeError):
            db[b"1"] = "text"


def test_a_new_log_is_synced_together_with_its_folder(tmp_path, monkeypatch):
    synced, real = [], os.fsync

    def fsync(handle):
        synced.append(os.fstat(handle))
        real(handle)

    monkeypatch.setattr(layerstore.os, "fsync", fsync)
    with Store(tmp_path / "db"):
        folders = {s.st_ino for s in synced if stat.S_ISDIR(s.st_mode)}
    assert folders == {(tmp_path / "db").stat().st_ino, tmp_path.stat().st_ino}
