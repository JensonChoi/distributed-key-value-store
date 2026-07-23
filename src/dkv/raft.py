from __future__ import annotations

import asyncio
import contextlib
import random
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol

from dkv.config import StorageConfig, TimingConfig
from dkv.model import LogEntry, Membership, Role
from dkv.state_machine import KeyValueStateMachine
from dkv.storage import RaftStorage


class NotLeaderError(RuntimeError):
    def __init__(self, leader_id: str | None) -> None:
        super().__init__("node is not the leader")
        self.leader_id = leader_id


class QuorumUnavailableError(TimeoutError):
    pass


class MembershipChangeError(RuntimeError):
    pass


class RaftTransport(Protocol):
    async def request_vote(
        self, peer_id: str, shard_id: int, request: dict[str, Any]
    ) -> dict[str, Any]: ...

    async def append_entries(
        self, peer_id: str, shard_id: int, request: dict[str, Any]
    ) -> dict[str, Any]: ...

    async def install_snapshot(
        self,
        peer_id: str,
        shard_id: int,
        metadata: dict[str, Any],
        snapshot: bytes,
    ) -> dict[str, Any]: ...

    async def timeout_now(
        self, peer_id: str, shard_id: int, request: dict[str, Any]
    ) -> dict[str, Any]: ...


@dataclass(frozen=True, slots=True)
class RaftStatus:
    shard_id: int
    node_id: str
    role: Role
    term: int
    leader_id: str | None
    commit_index: int
    applied_index: int
    last_log_index: int
    snapshot_index: int
    membership: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "node_id": self.node_id,
            "role": self.role,
            "term": self.term,
            "leader_id": self.leader_id,
            "commit_index": self.commit_index,
            "applied_index": self.applied_index,
            "last_log_index": self.last_log_index,
            "snapshot_index": self.snapshot_index,
            "membership": self.membership,
        }


class RaftGroup:
    def __init__(
        self,
        *,
        cluster_id: str,
        shard_id: int,
        node_id: str,
        initial_voters: set[str],
        addresses: dict[str, str],
        storage_config: StorageConfig,
        timing: TimingConfig,
        transport: RaftTransport,
    ) -> None:
        self.cluster_id = cluster_id
        self.shard_id = shard_id
        self.node_id = node_id
        self.timing = timing
        self.transport = transport
        self.storage_config = storage_config
        self.storage = RaftStorage(storage_config.root / f"shard-{shard_id}")
        self.machine = KeyValueStateMachine()
        self.membership = Membership(
            voters=set(initial_voters),
            learners=set(),
            addresses=dict(addresses),
        )

        term, voted_for, persisted_commit, entries, snapshot = self.storage.load()
        self.current_term = term
        self.voted_for = voted_for
        self.log = entries
        self.snapshot_index = 0
        self.snapshot_term = 0
        if snapshot is not None:
            self.snapshot_index = int(snapshot["last_included_index"])
            self.snapshot_term = int(snapshot["last_included_term"])
            self.machine.restore(snapshot["state"])
            self.membership = Membership.from_dict(snapshot["membership"])

        self.commit_index = max(self.snapshot_index, persisted_commit)
        self.last_applied = self.snapshot_index
        self.role: Role = "follower"
        self.leader_id: str | None = None
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self._results: dict[int, dict[str, Any]] = {}
        self._lock = asyncio.Lock()
        self._commit_changed = asyncio.Condition(self._lock)
        self._replicate_now = asyncio.Event()
        self._stop = asyncio.Event()
        self._ticker_task: asyncio.Task[None] | None = None
        self._election_task: asyncio.Task[None] | None = None
        self._membership_lock = asyncio.Lock()
        self._last_snapshot_applied = self.snapshot_index
        self._recover_committed()
        self._reset_election_deadline()

    def _recover_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self._entry_at(self.last_applied)
            if entry is None:
                continue
            if entry.kind == "command":
                self._results[entry.index] = self.machine.apply(entry.payload, entry.index)
            elif entry.kind == "membership":
                self.membership = Membership.from_dict(entry.payload)

    @property
    def last_log_index(self) -> int:
        return self.log[-1].index if self.log else self.snapshot_index

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else self.snapshot_term

    def _reset_election_deadline(self) -> None:
        timeout = random.uniform(
            self.timing.election_min_ms / 1000,
            self.timing.election_max_ms / 1000,
        )
        self._election_deadline = time.monotonic() + timeout

    def _term_at(self, index: int) -> int | None:
        if index == self.snapshot_index:
            return self.snapshot_term
        if index < self.snapshot_index:
            return None
        offset = index - self.snapshot_index - 1
        if 0 <= offset < len(self.log):
            return self.log[offset].term
        return None

    def _entry_at(self, index: int) -> LogEntry | None:
        if index <= self.snapshot_index:
            return None
        offset = index - self.snapshot_index - 1
        if 0 <= offset < len(self.log):
            return self.log[offset]
        return None

    def _entries_from(self, index: int, limit: int = 128) -> list[LogEntry]:
        start = max(index - self.snapshot_index - 1, 0)
        return self.log[start : start + limit]

    async def start(self) -> None:
        if self._ticker_task is None:
            self._ticker_task = asyncio.create_task(
                self._ticker(), name=f"raft-{self.shard_id}-ticker"
            )

    async def stop(self) -> None:
        self._stop.set()
        self._replicate_now.set()
        tasks = [task for task in (self._ticker_task, self._election_task) if task is not None]
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self.storage.close()

    async def _ticker(self) -> None:
        interval = self.timing.heartbeat_ms / 1000
        while not self._stop.is_set():
            if self.role == "leader":
                await self._replicate_round()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._replicate_now.wait(), timeout=interval)
                self._replicate_now.clear()
            else:
                if time.monotonic() >= self._election_deadline and (
                    self._election_task is None or self._election_task.done()
                ):
                    self._election_task = asyncio.create_task(self._start_election())
                await asyncio.sleep(min(interval, 0.05))

    async def _start_election(self) -> None:
        async with self._lock:
            if self.node_id not in self.membership.voters:
                self._reset_election_deadline()
                return
            self.role = "candidate"
            self.current_term += 1
            election_term = self.current_term
            self.voted_for = self.node_id
            self.leader_id = None
            self.storage.persist_hard_state(self.current_term, self.voted_for)
            self._reset_election_deadline()
            request = {
                "cluster_id": self.cluster_id,
                "term": election_term,
                "candidate_id": self.node_id,
                "last_log_index": self.last_log_index,
                "last_log_term": self.last_log_term,
            }
            voters = set(self.membership.voters)
            if self.membership.joint_old is not None:
                voters |= self.membership.joint_old
            if self.membership.joint_new is not None:
                voters |= self.membership.joint_new

        votes = {self.node_id}

        async def ask(peer_id: str) -> tuple[str, dict[str, Any] | None]:
            try:
                response = await asyncio.wait_for(
                    self.transport.request_vote(peer_id, self.shard_id, request),
                    self.timing.rpc_timeout_ms / 1000,
                )
                return peer_id, response
            except (TimeoutError, OSError):
                return peer_id, None

        responses = await asyncio.gather(*(ask(peer) for peer in voters - {self.node_id}))
        async with self._lock:
            if self.role != "candidate" or self.current_term != election_term:
                return
            for peer_id, response in responses:
                if response is None:
                    continue
                response_term = int(response["term"])
                if response_term > self.current_term:
                    self._become_follower_locked(response_term, None)
                    return
                if bool(response.get("vote_granted")):
                    votes.add(peer_id)
            if self.membership.has_quorum(votes):
                await self._become_leader_locked()

    def _become_follower_locked(self, term: int, leader_id: str | None) -> None:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.storage.persist_hard_state(term, None)
        self.role = "follower"
        self.leader_id = leader_id
        self._reset_election_deadline()

    async def _become_leader_locked(self) -> None:
        self.role = "leader"
        self.leader_id = self.node_id
        next_value = self.last_log_index + 1
        self.next_index = {
            peer: next_value for peer in self.membership.all_replicas() - {self.node_id}
        }
        self.match_index = {peer: 0 for peer in self.membership.all_replicas()}
        self.match_index[self.node_id] = self.last_log_index
        self._append_local_locked("noop", {})
        self.match_index[self.node_id] = self.last_log_index
        self._replicate_now.set()
        if self.membership.joint_new is not None:
            final = self.membership.copy()
            final.voters = set(self.membership.joint_new)
            final.learners -= final.voters
            final.joint_old = None
            final.joint_new = None
            self._append_local_locked("membership", final.to_dict())

    async def handle_request_vote(self, request: dict[str, Any]) -> dict[str, Any]:
        self._validate_cluster(request)
        async with self._lock:
            term = int(request["term"])
            if term < self.current_term:
                return {"term": self.current_term, "vote_granted": False}
            if term > self.current_term:
                self._become_follower_locked(term, None)
            candidate_id = str(request["candidate_id"])
            can_vote = self.voted_for in (None, candidate_id)
            candidate_log = (int(request["last_log_term"]), int(request["last_log_index"]))
            local_log = (self.last_log_term, self.last_log_index)
            up_to_date = candidate_log >= local_log
            eligible = candidate_id in self.membership.voters
            if self.membership.joint_old is not None and self.membership.joint_new is not None:
                eligible = candidate_id in (self.membership.joint_old | self.membership.joint_new)
            granted = can_vote and up_to_date and eligible
            if granted:
                self.voted_for = candidate_id
                self.storage.persist_hard_state(self.current_term, self.voted_for)
                self._reset_election_deadline()
            return {"term": self.current_term, "vote_granted": granted}

    async def handle_append_entries(self, request: dict[str, Any]) -> dict[str, Any]:
        self._validate_cluster(request)
        async with self._lock:
            term = int(request["term"])
            if term < self.current_term:
                return {
                    "term": self.current_term,
                    "success": False,
                    "match_index": self.last_log_index,
                    "conflict_index": self.last_log_index + 1,
                }
            leader_id = str(request["leader_id"])
            self._become_follower_locked(term, leader_id)
            prev_index = int(request["prev_log_index"])
            prev_term = int(request["prev_log_term"])
            local_prev_term = self._term_at(prev_index)
            if local_prev_term != prev_term:
                conflict_index = self._conflict_index(prev_index, local_prev_term)
                return {
                    "term": self.current_term,
                    "success": False,
                    "match_index": min(prev_index - 1, self.last_log_index),
                    "conflict_index": conflict_index,
                }

            for raw_entry in request.get("entries", []):
                entry = LogEntry.from_dict(raw_entry)
                existing_term = self._term_at(entry.index)
                if existing_term is not None and existing_term != entry.term:
                    self._truncate_locked(entry.index - 1)
                    existing_term = None
                if existing_term is None:
                    if entry.index != self.last_log_index + 1:
                        return {
                            "term": self.current_term,
                            "success": False,
                            "match_index": self.last_log_index,
                            "conflict_index": self.last_log_index + 1,
                        }
                    self.storage.append_entry(entry)
                    self.log.append(entry)

            leader_commit = int(request["leader_commit"])
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, self.last_log_index)
                self.storage.persist_commit(self.commit_index)
                self._apply_committed_locked()
            return {
                "term": self.current_term,
                "success": True,
                "match_index": self.last_log_index,
            }

    def _conflict_index(self, index: int, term: int | None) -> int:
        if term is None:
            return max(self.snapshot_index + 1, min(index, self.last_log_index + 1))
        while index > self.snapshot_index + 1 and self._term_at(index - 1) == term:
            index -= 1
        return index

    def _truncate_locked(self, after: int) -> None:
        if after < self.commit_index:
            raise RuntimeError("attempted to truncate committed Raft entries")
        self.storage.truncate_suffix(after)
        self.log = [entry for entry in self.log if entry.index <= after]

    async def _replicate_round(self) -> set[str]:
        async with self._lock:
            if self.role != "leader":
                return set()
            peers = self.membership.all_replicas() - {self.node_id}
            term = self.current_term
        acknowledgements = {self.node_id}

        async def replicate(peer: str) -> tuple[str, bool]:
            return peer, await self._replicate_peer(peer, term)

        responses = await asyncio.gather(*(replicate(peer) for peer in peers))
        for peer, responded in responses:
            if responded:
                acknowledgements.add(peer)
        async with self._lock:
            if self.role == "leader" and self.current_term == term:
                self._advance_commit_locked()
        return acknowledgements

    async def _replicate_peer(self, peer_id: str, expected_term: int) -> bool:
        async with self._lock:
            if self.role != "leader" or self.current_term != expected_term:
                return False
            next_index = self.next_index.get(peer_id, self.last_log_index + 1)
            if next_index <= self.snapshot_index:
                snapshot_path = self.storage.snapshot_path
                if not snapshot_path.exists():
                    return False
                snapshot = snapshot_path.read_bytes()
                metadata = {
                    "cluster_id": self.cluster_id,
                    "term": self.current_term,
                    "leader_id": self.node_id,
                    "last_included_index": self.snapshot_index,
                    "last_included_term": self.snapshot_term,
                }
                request: dict[str, Any] | None = None
            else:
                entries = self._entries_from(next_index)
                request = {
                    "cluster_id": self.cluster_id,
                    "term": self.current_term,
                    "leader_id": self.node_id,
                    "prev_log_index": next_index - 1,
                    "prev_log_term": self._term_at(next_index - 1),
                    "entries": [entry.to_dict() for entry in entries],
                    "leader_commit": self.commit_index,
                }
                snapshot = b""
                metadata = {}
        try:
            if request is None:
                response = await asyncio.wait_for(
                    self.transport.install_snapshot(peer_id, self.shard_id, metadata, snapshot),
                    self.timing.rpc_timeout_ms / 1000,
                )
            else:
                response = await asyncio.wait_for(
                    self.transport.append_entries(peer_id, self.shard_id, request),
                    self.timing.rpc_timeout_ms / 1000,
                )
        except (TimeoutError, OSError):
            return False

        async with self._lock:
            if self.role != "leader" or self.current_term != expected_term:
                return False
            response_term = int(response["term"])
            if response_term > self.current_term:
                self._become_follower_locked(response_term, None)
                return False
            if request is None:
                if bool(response.get("success")):
                    self.match_index[peer_id] = self.snapshot_index
                    self.next_index[peer_id] = self.snapshot_index + 1
                return response_term == expected_term
            if bool(response.get("success")):
                match_index = int(response["match_index"])
                self.match_index[peer_id] = max(self.match_index.get(peer_id, 0), match_index)
                self.next_index[peer_id] = match_index + 1
            else:
                self.next_index[peer_id] = max(
                    self.snapshot_index,
                    int(response.get("conflict_index", next_index - 1)),
                )
            return response_term == expected_term

    def _advance_commit_locked(self) -> None:
        for index in range(self.last_log_index, self.commit_index, -1):
            if self._term_at(index) != self.current_term:
                continue
            acknowledgements = {
                node_id for node_id, matched in self.match_index.items() if matched >= index
            }
            acknowledgements.add(self.node_id)
            if self.membership.has_quorum(acknowledgements):
                self.commit_index = index
                self.storage.persist_commit(self.commit_index)
                self._apply_committed_locked()
                break

    def _apply_committed_locked(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self._entry_at(self.last_applied)
            if entry is None:
                continue
            if entry.kind == "command":
                self._results[entry.index] = self.machine.apply(entry.payload, entry.index)
            elif entry.kind == "membership":
                self.membership = Membership.from_dict(entry.payload)
                if self.role == "leader":
                    for peer in self.membership.all_replicas() - {self.node_id}:
                        self.next_index.setdefault(peer, self.last_log_index + 1)
                        self.match_index.setdefault(peer, 0)
            self._commit_changed.notify_all()
        if self._should_snapshot_locked():
            self._create_snapshot_locked()

    def _should_snapshot_locked(self) -> bool:
        return self.last_applied > self.snapshot_index and (
            self.last_applied - self._last_snapshot_applied >= self.storage_config.snapshot_entries
            or self.storage.wal.size >= self.storage_config.snapshot_bytes
        )

    def _create_snapshot_locked(self) -> None:
        index = self.last_applied
        term = self._term_at(index)
        if term is None:
            return
        self.storage.save_snapshot(
            last_included_index=index,
            last_included_term=term,
            state=self.machine.dump(),
            membership=self.membership,
        )
        self.log = [entry for entry in self.log if entry.index > index]
        self.snapshot_index = index
        self.snapshot_term = term
        self._last_snapshot_applied = index
        self.storage.compact(self.log, self.current_term, self.voted_for, self.commit_index)

    async def handle_install_snapshot(
        self, metadata: dict[str, Any], snapshot_bytes: bytes
    ) -> dict[str, Any]:
        self._validate_cluster(metadata)
        async with self._lock:
            term = int(metadata["term"])
            if term < self.current_term:
                return {"term": self.current_term, "success": False}
            self._become_follower_locked(term, str(metadata["leader_id"]))
            incoming_index = int(metadata["last_included_index"])
            if incoming_index <= self.snapshot_index:
                return {"term": self.current_term, "success": True}
            snapshot = self.storage.install_snapshot_bytes(snapshot_bytes)
            if int(snapshot["last_included_index"]) != incoming_index:
                raise ValueError("snapshot metadata does not match snapshot content")
            self.snapshot_index = incoming_index
            self.snapshot_term = int(snapshot["last_included_term"])
            self.log = [entry for entry in self.log if entry.index > incoming_index]
            self.commit_index = max(self.commit_index, incoming_index)
            self.last_applied = max(self.last_applied, incoming_index)
            self.machine.restore(snapshot["state"])
            self.membership = Membership.from_dict(snapshot["membership"])
            self.storage.compact(self.log, self.current_term, self.voted_for, self.commit_index)
            return {"term": self.current_term, "success": True}

    def _append_local_locked(self, kind: str, payload: dict[str, Any]) -> LogEntry:
        entry = LogEntry(
            index=self.last_log_index + 1,
            term=self.current_term,
            kind=kind,
            payload=payload,
        )
        self.storage.append_entry(entry)
        self.log.append(entry)
        self.match_index[self.node_id] = entry.index
        return entry

    async def propose(self, command: dict[str, Any]) -> dict[str, Any]:
        async with self._lock:
            if self.role != "leader":
                raise NotLeaderError(self.leader_id)
            entry = self._append_local_locked("command", command)
            self._replicate_now.set()
        await self._wait_for_applied(entry.index)
        result = self._results.get(entry.index)
        if result is None:
            raise QuorumUnavailableError("entry was not applied")
        return result

    async def _propose_membership(self, membership: Membership) -> None:
        async with self._lock:
            if self.role != "leader":
                raise NotLeaderError(self.leader_id)
            entry = self._append_local_locked("membership", membership.to_dict())
            self._replicate_now.set()
        await self._wait_for_applied(entry.index)

    async def _wait_for_applied(self, index: int) -> None:
        deadline = time.monotonic() + self.timing.operation_timeout_ms / 1000
        async with self._commit_changed:
            while self.last_applied < index:
                if self.role != "leader":
                    raise NotLeaderError(self.leader_id)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise QuorumUnavailableError("timed out waiting for a Raft quorum")
                try:
                    await asyncio.wait_for(self._commit_changed.wait(), remaining)
                except TimeoutError as error:
                    raise QuorumUnavailableError("timed out waiting for a Raft quorum") from error

    async def linearizable_read(self, key: str) -> dict[str, Any] | None:
        async with self._lock:
            if self.role != "leader":
                raise NotLeaderError(self.leader_id)
            term = self.current_term
        acknowledgements = await self._replicate_round()
        async with self._lock:
            if self.role != "leader" or self.current_term != term:
                raise NotLeaderError(self.leader_id)
            if not self.membership.has_quorum(acknowledgements):
                raise QuorumUnavailableError("could not confirm leadership with a quorum")
            record = self.machine.get(key)
            if record is None:
                return None
            return {"value": record.value, "version": record.version}

    async def add_member(self, node_id: str, address: str) -> dict[str, Any]:
        async with self._membership_lock:
            if node_id in self.membership.voters:
                return self.membership.to_dict()
            if self.membership.joint_old is not None:
                raise MembershipChangeError("another membership change is in progress")
            learner = self.membership.copy()
            learner.addresses[node_id] = address.rstrip("/")
            learner.learners.add(node_id)
            await self._propose_membership(learner)
            await self._wait_for_catchup(node_id)

            old = set(self.membership.voters)
            new = old | {node_id}
            joint = self.membership.copy()
            joint.joint_old = old
            joint.joint_new = new
            await self._propose_membership(joint)

            final = joint.copy()
            final.voters = new
            final.learners.discard(node_id)
            final.joint_old = None
            final.joint_new = None
            await self._propose_membership(final)
            return self.membership.to_dict()

    async def remove_member(self, node_id: str) -> dict[str, Any]:
        async with self._membership_lock:
            if node_id not in self.membership.voters:
                return self.membership.to_dict()
            if len(self.membership.voters) <= 1:
                raise MembershipChangeError("cannot remove the final voter")
            if self.membership.joint_old is not None:
                raise MembershipChangeError("another membership change is in progress")
            old = set(self.membership.voters)
            new = old - {node_id}
            joint = self.membership.copy()
            joint.joint_old = old
            joint.joint_new = new
            await self._propose_membership(joint)
            if node_id == self.node_id:
                target = max(new, key=lambda peer: self.match_index.get(peer, 0))
                await self._transfer_leadership(target)
                return self.membership.to_dict()
            final = joint.copy()
            final.voters = new
            final.learners.discard(node_id)
            final.joint_old = None
            final.joint_new = None
            await self._propose_membership(final)
            return self.membership.to_dict()

    async def _wait_for_catchup(self, node_id: str) -> None:
        deadline = time.monotonic() + self.timing.operation_timeout_ms / 1000
        while time.monotonic() < deadline:
            async with self._lock:
                if self.role != "leader":
                    raise NotLeaderError(self.leader_id)
                target = self.commit_index
                matched = self.match_index.get(node_id, 0)
                term = self.current_term
            if matched >= target:
                return
            await self._replicate_peer(node_id, term)
            await asyncio.sleep(self.timing.heartbeat_ms / 1000)
        raise MembershipChangeError("learner did not catch up before the timeout")

    async def _transfer_leadership(self, target: str) -> None:
        request = {
            "cluster_id": self.cluster_id,
            "term": self.current_term,
            "leader_id": self.node_id,
        }
        try:
            await self.transport.timeout_now(target, self.shard_id, request)
        finally:
            async with self._lock:
                self.role = "follower"
                self.leader_id = None
                self._reset_election_deadline()

    async def handle_timeout_now(self, request: dict[str, Any]) -> dict[str, Any]:
        self._validate_cluster(request)
        async with self._lock:
            term = int(request["term"])
            if term < self.current_term:
                return {"term": self.current_term, "accepted": False}
            self._election_deadline = time.monotonic()
            return {"term": self.current_term, "accepted": True}

    def _validate_cluster(self, request: dict[str, Any]) -> None:
        if request.get("cluster_id") != self.cluster_id:
            raise ValueError("cluster id mismatch")

    async def status(self) -> RaftStatus:
        async with self._lock:
            return RaftStatus(
                shard_id=self.shard_id,
                node_id=self.node_id,
                role=self.role,
                term=self.current_term,
                leader_id=self.leader_id,
                commit_index=self.commit_index,
                applied_index=self.last_applied,
                last_log_index=self.last_log_index,
                snapshot_index=self.snapshot_index,
                membership=self.membership.to_dict(),
            )

    async def force_election_for_test(self) -> None:
        self._election_deadline = time.monotonic()


class InMemoryTransport:
    """Deterministic transport used by unit tests and small simulations."""

    def __init__(self) -> None:
        self.groups: dict[tuple[str, int], RaftGroup] = {}
        self.blocked: set[tuple[str, str]] = set()
        self.source: str | None = None

    def register(self, node_id: str, shard_id: int, group: RaftGroup) -> None:
        self.groups[(node_id, shard_id)] = group

    def block(self, source: str, destination: str) -> None:
        self.blocked.add((source, destination))

    def heal(self) -> None:
        self.blocked.clear()

    async def _call(
        self,
        peer_id: str,
        shard_id: int,
        callback: Callable[[RaftGroup], Awaitable[dict[str, Any]]],
    ) -> dict[str, Any]:
        if self.source is not None and (self.source, peer_id) in self.blocked:
            raise TimeoutError
        group = self.groups[(peer_id, shard_id)]
        return await callback(group)

    async def request_vote(
        self, peer_id: str, shard_id: int, request: dict[str, Any]
    ) -> dict[str, Any]:
        source = str(request["candidate_id"])
        if (source, peer_id) in self.blocked:
            raise TimeoutError
        return await self.groups[(peer_id, shard_id)].handle_request_vote(request)

    async def append_entries(
        self, peer_id: str, shard_id: int, request: dict[str, Any]
    ) -> dict[str, Any]:
        source = str(request["leader_id"])
        if (source, peer_id) in self.blocked:
            raise TimeoutError
        return await self.groups[(peer_id, shard_id)].handle_append_entries(request)

    async def install_snapshot(
        self,
        peer_id: str,
        shard_id: int,
        metadata: dict[str, Any],
        snapshot: bytes,
    ) -> dict[str, Any]:
        source = str(metadata["leader_id"])
        if (source, peer_id) in self.blocked:
            raise TimeoutError
        return await self.groups[(peer_id, shard_id)].handle_install_snapshot(metadata, snapshot)

    async def timeout_now(
        self, peer_id: str, shard_id: int, request: dict[str, Any]
    ) -> dict[str, Any]:
        return await self.groups[(peer_id, shard_id)].handle_timeout_now(request)


def command(
    operation: str,
    key: str,
    *,
    value: str | None = None,
    expected_version: int | None = None,
    request_id: str | None = None,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "operation": operation,
        "key": key,
        "request_id": request_id or str(uuid.uuid4()),
    }
    if value is not None:
        result["value"] = value
    if operation == "cas":
        result["expected_version"] = expected_version
    return result
