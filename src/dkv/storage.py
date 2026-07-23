from __future__ import annotations

import json
import os
import struct
import zlib
from pathlib import Path
from typing import Any, BinaryIO

from dkv.model import LogEntry, Membership

HEADER = struct.Struct(">I")
CHECKSUM = struct.Struct(">I")
MAX_RECORD_BYTES = 16 * 1024 * 1024


class CorruptWalError(RuntimeError):
    pass


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class Wal:
    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self._file: BinaryIO = path.open("a+b", buffering=0)

    @property
    def size(self) -> int:
        return self.path.stat().st_size

    def append(self, record: dict[str, Any], *, sync: bool = True) -> None:
        payload = json.dumps(record, separators=(",", ":"), sort_keys=True).encode()
        if len(payload) > MAX_RECORD_BYTES:
            raise ValueError("WAL record is too large")
        frame = HEADER.pack(len(payload)) + payload + CHECKSUM.pack(zlib.crc32(payload))
        self._file.seek(0, os.SEEK_END)
        self._file.write(frame)
        if sync:
            os.fsync(self._file.fileno())

    def replay(self) -> list[dict[str, Any]]:
        self._file.flush()
        self._file.seek(0)
        records: list[dict[str, Any]] = []
        good_offset = 0
        while True:
            header = self._file.read(HEADER.size)
            if not header:
                break
            if len(header) != HEADER.size:
                self._truncate(good_offset)
                break
            (length,) = HEADER.unpack(header)
            if length > MAX_RECORD_BYTES:
                raise CorruptWalError(f"invalid WAL record length at offset {good_offset}")
            payload = self._file.read(length)
            checksum = self._file.read(CHECKSUM.size)
            if len(payload) != length or len(checksum) != CHECKSUM.size:
                self._truncate(good_offset)
                break
            (expected,) = CHECKSUM.unpack(checksum)
            if zlib.crc32(payload) != expected:
                raise CorruptWalError(f"WAL checksum mismatch at offset {good_offset}")
            try:
                decoded = json.loads(payload)
            except json.JSONDecodeError as error:
                raise CorruptWalError(f"invalid WAL JSON at offset {good_offset}") from error
            if not isinstance(decoded, dict):
                raise CorruptWalError(f"invalid WAL record at offset {good_offset}")
            records.append(decoded)
            good_offset = self._file.tell()
        self._file.seek(0, os.SEEK_END)
        return records

    def rewrite(self, records: list[dict[str, Any]]) -> None:
        temporary = self.path.with_suffix(".wal.tmp")
        with temporary.open("wb", buffering=0) as handle:
            for record in records:
                payload = json.dumps(record, separators=(",", ":"), sort_keys=True).encode()
                handle.write(
                    HEADER.pack(len(payload)) + payload + CHECKSUM.pack(zlib.crc32(payload))
                )
            os.fsync(handle.fileno())
        os.replace(temporary, self.path)
        _sync_directory(self.path.parent)
        self._file.close()
        self._file = self.path.open("a+b", buffering=0)

    def _truncate(self, offset: int) -> None:
        self._file.truncate(offset)
        os.fsync(self._file.fileno())

    def close(self) -> None:
        self._file.close()


class RaftStorage:
    def __init__(self, root: Path) -> None:
        root.mkdir(parents=True, exist_ok=True)
        self.root = root
        self.wal = Wal(root / "raft.wal")
        self.snapshot_path = root / "snapshot.json"

    def load(
        self,
    ) -> tuple[int, str | None, int, list[LogEntry], dict[str, Any] | None]:
        term = 0
        voted_for: str | None = None
        entries: list[LogEntry] = []
        snapshot = self.load_snapshot()
        snapshot_index = 0 if snapshot is None else int(snapshot["last_included_index"])
        commit_index = snapshot_index
        for record in self.wal.replay():
            kind = record.get("record")
            if kind == "hard_state":
                term = int(record["term"])
                value = record.get("voted_for")
                voted_for = None if value is None else str(value)
            elif kind == "commit":
                commit_index = max(commit_index, int(record["index"]))
            elif kind == "entry":
                entry = LogEntry.from_dict(record["entry"])
                if entry.index > snapshot_index:
                    entries = [existing for existing in entries if existing.index < entry.index]
                    entries.append(entry)
            elif kind == "truncate":
                after = int(record["after"])
                entries = [entry for entry in entries if entry.index <= after]
        last_index = entries[-1].index if entries else snapshot_index
        return term, voted_for, min(commit_index, last_index), entries, snapshot

    def persist_hard_state(self, term: int, voted_for: str | None) -> None:
        self.wal.append({"record": "hard_state", "term": term, "voted_for": voted_for})

    def append_entry(self, entry: LogEntry) -> None:
        self.wal.append({"record": "entry", "entry": entry.to_dict()})

    def persist_commit(self, index: int) -> None:
        self.wal.append({"record": "commit", "index": index})

    def truncate_suffix(self, after: int) -> None:
        self.wal.append({"record": "truncate", "after": after})

    def save_snapshot(
        self,
        *,
        last_included_index: int,
        last_included_term: int,
        state: dict[str, Any],
        membership: Membership,
    ) -> bytes:
        content: dict[str, Any] = {
            "last_included_index": last_included_index,
            "last_included_term": last_included_term,
            "state": state,
            "membership": membership.to_dict(),
        }
        canonical = json.dumps(content, separators=(",", ":"), sort_keys=True).encode()
        envelope = {
            "checksum": f"{zlib.crc32(canonical):08x}",
            "content": content,
        }
        payload = json.dumps(envelope, separators=(",", ":"), sort_keys=True).encode()
        temporary = self.snapshot_path.with_suffix(".json.tmp")
        with temporary.open("wb", buffering=0) as handle:
            handle.write(payload)
            os.fsync(handle.fileno())
        os.replace(temporary, self.snapshot_path)
        _sync_directory(self.snapshot_path.parent)
        return payload

    def install_snapshot_bytes(self, payload: bytes) -> dict[str, Any]:
        snapshot = self._decode_snapshot(payload)
        temporary = self.snapshot_path.with_suffix(".json.tmp")
        with temporary.open("wb", buffering=0) as handle:
            handle.write(payload)
            os.fsync(handle.fileno())
        os.replace(temporary, self.snapshot_path)
        _sync_directory(self.snapshot_path.parent)
        return snapshot

    def load_snapshot(self) -> dict[str, Any] | None:
        if not self.snapshot_path.exists():
            return None
        return self._decode_snapshot(self.snapshot_path.read_bytes())

    @staticmethod
    def _decode_snapshot(payload: bytes) -> dict[str, Any]:
        envelope = json.loads(payload)
        content = envelope["content"]
        canonical = json.dumps(content, separators=(",", ":"), sort_keys=True).encode()
        if envelope["checksum"] != f"{zlib.crc32(canonical):08x}":
            raise CorruptWalError("snapshot checksum mismatch")
        if not isinstance(content, dict):
            raise CorruptWalError("invalid snapshot content")
        return content

    def compact(
        self,
        entries: list[LogEntry],
        term: int,
        voted_for: str | None,
        commit_index: int,
    ) -> None:
        records: list[dict[str, Any]] = [
            {"record": "hard_state", "term": term, "voted_for": voted_for},
            {"record": "commit", "index": commit_index},
        ]
        records.extend({"record": "entry", "entry": entry.to_dict()} for entry in entries)
        self.wal.rewrite(records)

    def close(self) -> None:
        self.wal.close()
