import asyncio
from pathlib import Path

import pytest

from dkv.config import StorageConfig, TimingConfig
from dkv.raft import InMemoryTransport, QuorumUnavailableError, RaftGroup, command


async def make_cluster(
    tmp_path: Path, *, snapshot_entries: int = 100
) -> tuple[list[RaftGroup], InMemoryTransport]:
    transport = InMemoryTransport()
    nodes = {"n1": "memory://n1", "n2": "memory://n2", "n3": "memory://n3"}
    timing = TimingConfig(
        heartbeat_ms=20,
        election_min_ms=80,
        election_max_ms=150,
        rpc_timeout_ms=50,
        operation_timeout_ms=800,
    )
    groups = []
    for node_id in nodes:
        group = RaftGroup(
            cluster_id="test",
            shard_id=0,
            node_id=node_id,
            initial_voters=set(nodes),
            addresses=nodes,
            storage_config=StorageConfig(
                root=tmp_path / node_id,
                snapshot_entries=snapshot_entries,
                snapshot_bytes=1024 * 1024,
            ),
            timing=timing,
            transport=transport,
        )
        groups.append(group)
        transport.register(node_id, 0, group)
    for group in groups:
        await group.start()
    return groups, transport


async def wait_for_leader(groups: list[RaftGroup], timeout: float = 2) -> RaftGroup:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        leaders = [group for group in groups if (await group.status()).role == "leader"]
        if len(leaders) == 1:
            return leaders[0]
        await asyncio.sleep(0.02)
    raise AssertionError("cluster did not elect exactly one leader")


async def stop_all(groups: list[RaftGroup]) -> None:
    await asyncio.gather(*(group.stop() for group in groups))


@pytest.mark.asyncio
async def test_election_replication_and_linearizable_read(tmp_path: Path) -> None:
    groups, _transport = await make_cluster(tmp_path)
    try:
        leader = await wait_for_leader(groups)
        result = await leader.propose(command("put", "hello", value="world"))
        assert result["created"] is True
        assert await leader.linearizable_read("hello") == {
            "value": "world",
            "version": result["version"],
        }
        await asyncio.sleep(0.1)
        assert sum(group.machine.get("hello") is not None for group in groups) == 3
    finally:
        await stop_all(groups)


@pytest.mark.asyncio
async def test_minority_leader_cannot_make_progress(tmp_path: Path) -> None:
    groups, transport = await make_cluster(tmp_path)
    try:
        leader = await wait_for_leader(groups)
        followers = [group for group in groups if group is not leader]
        for follower in followers:
            transport.block(leader.node_id, follower.node_id)
            transport.block(follower.node_id, leader.node_id)
        with pytest.raises(QuorumUnavailableError):
            await leader.propose(command("put", "isolated", value="no"))
        replacement = await wait_for_leader(followers)
        result = await replacement.propose(command("put", "majority", value="yes"))
        assert result["created"] is True
    finally:
        await stop_all(groups)


@pytest.mark.asyncio
async def test_snapshot_is_created_after_threshold(tmp_path: Path) -> None:
    groups, _transport = await make_cluster(tmp_path, snapshot_entries=3)
    try:
        leader = await wait_for_leader(groups)
        for number in range(4):
            await leader.propose(command("put", f"k{number}", value=str(number)))
        assert leader.snapshot_index > 0
        assert leader.storage.snapshot_path.exists()
    finally:
        await stop_all(groups)


@pytest.mark.asyncio
async def test_lagging_follower_installs_snapshot(tmp_path: Path) -> None:
    groups, transport = await make_cluster(tmp_path, snapshot_entries=3)
    try:
        leader = await wait_for_leader(groups)
        lagging = next(group for group in groups if group is not leader)
        transport.block(leader.node_id, lagging.node_id)
        transport.block(lagging.node_id, leader.node_id)
        for number in range(6):
            await leader.propose(command("put", f"s{number}", value=str(number)))
        assert leader.snapshot_index > lagging.last_applied

        transport.heal()
        deadline = asyncio.get_running_loop().time() + 2
        while asyncio.get_running_loop().time() < deadline:
            if lagging.machine.get("s5") is not None:
                break
            await asyncio.sleep(0.03)
        assert lagging.machine.get("s5") is not None
        assert lagging.snapshot_index > 0
    finally:
        await stop_all(groups)


@pytest.mark.asyncio
async def test_add_and_remove_voter_with_joint_consensus(tmp_path: Path) -> None:
    groups, transport = await make_cluster(tmp_path)
    nodes = {
        "n1": "memory://n1",
        "n2": "memory://n2",
        "n3": "memory://n3",
        "n4": "memory://n4",
    }
    learner = RaftGroup(
        cluster_id="test",
        shard_id=0,
        node_id="n4",
        initial_voters={"n1", "n2", "n3"},
        addresses=nodes,
        storage_config=StorageConfig(root=tmp_path / "n4"),
        timing=groups[0].timing,
        transport=transport,
    )
    groups.append(learner)
    transport.register("n4", 0, learner)
    await learner.start()
    try:
        leader = await wait_for_leader(groups[:3])
        added = await leader.add_member("n4", "memory://n4")
        assert set(added["voters"]) == {"n1", "n2", "n3", "n4"}
        assert added["joint_old"] is None

        result = await leader.propose(command("put", "membership", value="replicated"))
        assert result["created"] is True
        deadline = asyncio.get_running_loop().time() + 1
        while asyncio.get_running_loop().time() < deadline:
            if learner.machine.get("membership") is not None:
                break
            await asyncio.sleep(0.02)
        assert learner.machine.get("membership") is not None

        removed = await leader.remove_member("n4")
        assert set(removed["voters"]) == {"n1", "n2", "n3"}
        assert removed["joint_old"] is None
    finally:
        await stop_all(groups)
