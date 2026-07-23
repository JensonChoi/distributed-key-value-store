from pathlib import Path

import pytest

from dkv.model import LogEntry, Membership
from dkv.storage import CorruptWalError, RaftStorage, Wal


def test_wal_replays_and_truncates_partial_tail(tmp_path: Path) -> None:
    path = tmp_path / "test.wal"
    wal = Wal(path)
    wal.append({"record": "one"})
    wal.append({"record": "two"})
    wal.close()
    with path.open("ab") as handle:
        handle.write(b"\x00\x00")

    reopened = Wal(path)
    assert reopened.replay() == [{"record": "one"}, {"record": "two"}]
    clean_size = reopened.size
    reopened.close()
    assert clean_size == path.stat().st_size


def test_wal_rejects_checksum_corruption(tmp_path: Path) -> None:
    path = tmp_path / "test.wal"
    wal = Wal(path)
    wal.append({"record": "one"})
    wal.close()
    content = bytearray(path.read_bytes())
    content[-1] ^= 0xFF
    path.write_bytes(content)

    reopened = Wal(path)
    with pytest.raises(CorruptWalError):
        reopened.replay()
    reopened.close()


def test_storage_snapshot_and_compaction(tmp_path: Path) -> None:
    storage = RaftStorage(tmp_path)
    entry = LogEntry(1, 1, "command", {"operation": "put"})
    storage.persist_hard_state(1, "n1")
    storage.append_entry(entry)
    membership = Membership({"n1"}, set(), {"n1": "http://n1"})
    storage.save_snapshot(
        last_included_index=1,
        last_included_term=1,
        state={"values": {}, "dedup": {}},
        membership=membership,
    )
    storage.persist_commit(1)
    storage.compact([], 1, "n1", 1)
    term, voted_for, commit_index, entries, snapshot = storage.load()
    assert (term, voted_for, commit_index, entries) == (1, "n1", 1, [])
    assert snapshot is not None
    assert snapshot["membership"]["voters"] == ["n1"]
    storage.close()
