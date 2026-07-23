from __future__ import annotations

import hashlib
from typing import Any

import httpx

from dkv.config import ClusterConfig
from dkv.raft import (
    MembershipChangeError,
    NotLeaderError,
    QuorumUnavailableError,
    RaftGroup,
    RaftTransport,
    command,
)


class HttpRaftTransport(RaftTransport):
    def __init__(self, config: ClusterConfig) -> None:
        self.config = config
        self.groups: dict[int, RaftGroup] = {}
        self.blocked: set[str] = set()
        timeout = config.timing.rpc_timeout_ms / 1000
        self.client = httpx.AsyncClient(timeout=timeout)

    def register_groups(self, groups: dict[int, RaftGroup]) -> None:
        self.groups = groups

    def _url(self, peer_id: str, shard_id: int, suffix: str) -> str:
        group = self.groups[shard_id]
        base = group.membership.addresses.get(peer_id) or self.config.nodes.get(peer_id)
        if base is None:
            raise OSError(f"address for peer {peer_id!r} is unknown")
        return f"{base}/internal/raft/{shard_id}/{suffix}"

    async def _post(
        self, peer_id: str, shard_id: int, suffix: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        if peer_id in self.blocked:
            raise TimeoutError
        try:
            response = await self.client.post(self._url(peer_id, shard_id, suffix), json=payload)
            response.raise_for_status()
            result = response.json()
            if not isinstance(result, dict):
                raise OSError("peer returned a non-object response")
            return result
        except httpx.HTTPError as error:
            raise OSError(str(error)) from error

    async def request_vote(
        self, peer_id: str, shard_id: int, request: dict[str, Any]
    ) -> dict[str, Any]:
        return await self._post(peer_id, shard_id, "request-vote", request)

    async def append_entries(
        self, peer_id: str, shard_id: int, request: dict[str, Any]
    ) -> dict[str, Any]:
        return await self._post(peer_id, shard_id, "append-entries", request)

    async def install_snapshot(
        self,
        peer_id: str,
        shard_id: int,
        metadata: dict[str, Any],
        snapshot: bytes,
    ) -> dict[str, Any]:
        if peer_id in self.blocked:
            raise TimeoutError
        import base64
        import json

        encoded = base64.urlsafe_b64encode(
            json.dumps(metadata, separators=(",", ":")).encode()
        ).decode()
        try:
            response = await self.client.post(
                self._url(peer_id, shard_id, "install-snapshot"),
                content=snapshot,
                headers={
                    "content-type": "application/octet-stream",
                    "x-dkv-snapshot-metadata": encoded,
                },
            )
            response.raise_for_status()
            result = response.json()
            if not isinstance(result, dict):
                raise OSError("peer returned a non-object response")
            return result
        except httpx.HTTPError as error:
            raise OSError(str(error)) from error

    async def timeout_now(
        self, peer_id: str, shard_id: int, request: dict[str, Any]
    ) -> dict[str, Any]:
        return await self._post(peer_id, shard_id, "timeout-now", request)

    async def close(self) -> None:
        await self.client.aclose()


class DistributedNode:
    def __init__(self, config: ClusterConfig) -> None:
        self.config = config
        self.transport = HttpRaftTransport(config)
        self.groups = {
            shard_id: RaftGroup(
                cluster_id=config.cluster_id,
                shard_id=shard_id,
                node_id=config.node_id,
                initial_voters=set(voters),
                addresses=config.nodes,
                storage_config=config.storage,
                timing=config.timing,
                transport=self.transport,
            )
            for shard_id, voters in config.shards.items()
        }
        self.transport.register_groups(self.groups)
        self.client = httpx.AsyncClient(timeout=config.timing.operation_timeout_ms / 1000)

    async def start(self) -> None:
        for group in self.groups.values():
            await group.start()

    async def stop(self) -> None:
        for group in self.groups.values():
            await group.stop()
        await self.transport.close()
        await self.client.aclose()

    def shard_for(self, key: str) -> int:
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        return int.from_bytes(digest[:8], "big") % self.config.shard_count

    @staticmethod
    def validate_key_value(key: str, value: str | None = None) -> None:
        if not key or len(key.encode("utf-8")) > 1024:
            raise ValueError("key must contain between 1 and 1024 UTF-8 bytes")
        if value is not None and len(value.encode("utf-8")) > 1024 * 1024:
            raise ValueError("value exceeds the 1 MiB limit")

    async def execute(
        self,
        *,
        operation: str,
        key: str,
        value: str | None = None,
        expected_version: int | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any] | None:
        self.validate_key_value(key, value)
        shard_id = self.shard_for(key)
        group = self.groups[shard_id]
        try:
            if operation == "get":
                result = await group.linearizable_read(key)
            else:
                result = await group.propose(
                    command(
                        operation,
                        key,
                        value=value,
                        expected_version=expected_version,
                        request_id=request_id,
                    )
                )
            if result is not None:
                result["shard"] = shard_id
            return result
        except NotLeaderError as error:
            return await self._route_operation(
                shard_id,
                {
                    "operation": operation,
                    "key": key,
                    "value": value,
                    "expected_version": expected_version,
                    "request_id": request_id,
                },
                error.leader_id,
            )

    async def execute_local(self, shard_id: int, payload: dict[str, Any]) -> dict[str, Any] | None:
        operation = str(payload["operation"])
        key = str(payload["key"])
        value_raw = payload.get("value")
        value = None if value_raw is None else str(value_raw)
        self.validate_key_value(key, value)
        group = self.groups[shard_id]
        if operation == "get":
            result = await group.linearizable_read(key)
        else:
            expected_raw = payload.get("expected_version")
            result = await group.propose(
                command(
                    operation,
                    key,
                    value=value,
                    expected_version=None if expected_raw is None else int(expected_raw),
                    request_id=(
                        None if payload.get("request_id") is None else str(payload["request_id"])
                    ),
                )
            )
        if result is not None:
            result["shard"] = shard_id
        return result

    async def _route_operation(
        self,
        shard_id: int,
        payload: dict[str, Any],
        leader_hint: str | None,
    ) -> dict[str, Any] | None:
        membership = self.groups[shard_id].membership
        candidates = list(membership.voters)
        if leader_hint in candidates:
            candidates.remove(leader_hint)
            candidates.insert(0, leader_hint)
        last_error: Exception | None = None
        for peer_id in candidates:
            if peer_id == self.config.node_id:
                continue
            address = membership.addresses.get(peer_id) or self.config.nodes.get(peer_id)
            if address is None:
                continue
            try:
                response = await self.client.post(
                    f"{address}/internal/client/{shard_id}",
                    json=payload,
                )
                if response.status_code == 409:
                    continue
                response.raise_for_status()
                body = response.json()
                if not isinstance(body, dict):
                    raise OSError("peer returned a non-object response")
                result = body.get("result")
                if result is not None and not isinstance(result, dict):
                    raise OSError("peer returned an invalid result")
                return result
            except httpx.HTTPError as error:
                last_error = error
        raise QuorumUnavailableError(
            "no shard leader could be reached"
            if last_error is None
            else f"no shard leader could be reached: {last_error}"
        )

    async def change_membership(
        self, shard_id: int, node_id: str, address: str | None, *, remove: bool
    ) -> dict[str, Any]:
        group = self.groups[shard_id]
        try:
            if remove:
                return await group.remove_member(node_id)
            if address is None:
                raise ValueError("an address is required when adding a member")
            return await group.add_member(node_id, address)
        except NotLeaderError as error:
            return await self._route_membership(
                shard_id, node_id, address, remove=remove, leader_hint=error.leader_id
            )

    async def _route_membership(
        self,
        shard_id: int,
        node_id: str,
        address: str | None,
        *,
        remove: bool,
        leader_hint: str | None,
    ) -> dict[str, Any]:
        membership = self.groups[shard_id].membership
        candidates = list(membership.voters)
        if leader_hint in candidates:
            candidates.remove(leader_hint)
            candidates.insert(0, leader_hint)
        for peer_id in candidates:
            if peer_id == self.config.node_id:
                continue
            base = membership.addresses.get(peer_id) or self.config.nodes.get(peer_id)
            if base is None:
                continue
            try:
                response = await self.client.request(
                    "DELETE" if remove else "PUT",
                    f"{base}/internal/client/{shard_id}/members/{node_id}",
                    json={} if remove else {"address": address},
                )
                if response.status_code == 409:
                    continue
                response.raise_for_status()
                result = response.json()
                if isinstance(result, dict):
                    return result
            except httpx.HTTPError:
                continue
        raise QuorumUnavailableError("no shard leader could be reached")

    async def status(self) -> dict[str, Any]:
        statuses = [await group.status() for group in self.groups.values()]
        return {
            "cluster_id": self.config.cluster_id,
            "node_id": self.config.node_id,
            "shard_count": self.config.shard_count,
            "shards": [status.to_dict() for status in statuses],
        }

    def block_peer(self, peer_id: str) -> None:
        if not self.config.test_mode:
            raise PermissionError("network controls require test mode")
        self.transport.blocked.add(peer_id)

    def unblock_peer(self, peer_id: str) -> None:
        if not self.config.test_mode:
            raise PermissionError("network controls require test mode")
        self.transport.blocked.discard(peer_id)


__all__ = [
    "DistributedNode",
    "MembershipChangeError",
    "NotLeaderError",
    "QuorumUnavailableError",
]
