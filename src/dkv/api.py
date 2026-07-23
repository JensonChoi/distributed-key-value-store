from __future__ import annotations

import base64
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any

from fastapi import FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel, Field

from dkv.node import DistributedNode
from dkv.raft import (
    MembershipChangeError,
    NotLeaderError,
    QuorumUnavailableError,
    RaftGroup,
)


class ValueBody(BaseModel):
    value: str


class CasBody(BaseModel):
    expected_version: int | None = None
    value: str


class MemberBody(BaseModel):
    address: str = Field(min_length=1)


def create_app(node: DistributedNode) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await node.start()
        try:
            yield
        finally:
            await node.stop()

    app = FastAPI(title="Distributed KV", version="0.1.0", lifespan=lifespan)

    def translate_error(error: Exception) -> HTTPException:
        if isinstance(error, ValueError):
            return HTTPException(400, str(error))
        if isinstance(error, NotLeaderError):
            return HTTPException(
                409,
                {"error": "not_leader", "leader_id": error.leader_id},
            )
        if isinstance(error, MembershipChangeError):
            return HTTPException(409, str(error))
        if isinstance(error, QuorumUnavailableError):
            return HTTPException(503, str(error))
        return HTTPException(500, "internal error")

    async def invoke(operation: str, key: str, **kwargs: Any) -> dict[str, Any] | None:
        try:
            return await node.execute(operation=operation, key=key, **kwargs)
        except Exception as error:
            raise translate_error(error) from error

    @app.put("/v1/kv/{key:path}")
    async def put_value(
        key: str,
        body: ValueBody,
        idempotency_key: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        result = await invoke(
            "put",
            key,
            value=body.value,
            request_id=idempotency_key or str(uuid.uuid4()),
        )
        assert result is not None
        return result

    @app.get("/v1/kv/{key:path}")
    async def get_value(key: str) -> dict[str, Any]:
        result = await invoke("get", key)
        if result is None:
            raise HTTPException(404, "key not found")
        return result

    @app.delete("/v1/kv/{key:path}")
    async def delete_value(
        key: str,
        idempotency_key: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        result = await invoke("delete", key, request_id=idempotency_key or str(uuid.uuid4()))
        assert result is not None
        return result

    @app.post("/v1/cas/{key:path}")
    async def compare_and_set(
        key: str,
        body: CasBody,
        idempotency_key: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        result = await invoke(
            "cas",
            key,
            value=body.value,
            expected_version=body.expected_version,
            request_id=idempotency_key or str(uuid.uuid4()),
        )
        assert result is not None
        if result.get("error") == "compare_failed":
            raise HTTPException(
                409,
                {
                    "error": "compare_failed",
                    "actual_version": result.get("actual_version"),
                },
            )
        return result

    @app.get("/v1/cluster")
    async def cluster_status() -> dict[str, Any]:
        return await node.status()

    @app.get("/v1/shards/{shard_id}")
    async def shard_status(shard_id: int) -> dict[str, Any]:
        group = node.groups.get(shard_id)
        if group is None:
            raise HTTPException(404, "unknown shard")
        return (await group.status()).to_dict()

    @app.put("/v1/shards/{shard_id}/members/{node_id}")
    async def add_member(shard_id: int, node_id: str, body: MemberBody) -> dict[str, Any]:
        try:
            return await node.change_membership(shard_id, node_id, body.address, remove=False)
        except Exception as error:
            raise translate_error(error) from error

    @app.delete("/v1/shards/{shard_id}/members/{node_id}")
    async def remove_member(shard_id: int, node_id: str) -> dict[str, Any]:
        try:
            return await node.change_membership(shard_id, node_id, None, remove=True)
        except Exception as error:
            raise translate_error(error) from error

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok", "node_id": node.config.node_id}

    def group_for(shard_id: int) -> RaftGroup:
        group = node.groups.get(shard_id)
        if group is None:
            raise HTTPException(404, "unknown shard")
        return group

    @app.post("/internal/raft/{shard_id}/request-vote")
    async def request_vote(shard_id: int, body: dict[str, Any]) -> dict[str, Any]:
        try:
            return await group_for(shard_id).handle_request_vote(body)
        except ValueError as error:
            raise HTTPException(400, str(error)) from error

    @app.post("/internal/raft/{shard_id}/append-entries")
    async def append_entries(shard_id: int, body: dict[str, Any]) -> dict[str, Any]:
        try:
            return await group_for(shard_id).handle_append_entries(body)
        except ValueError as error:
            raise HTTPException(400, str(error)) from error

    @app.post("/internal/raft/{shard_id}/install-snapshot")
    async def install_snapshot(
        shard_id: int,
        request: Request,
        x_dkv_snapshot_metadata: Annotated[str, Header()],
    ) -> dict[str, Any]:
        try:
            metadata = json.loads(base64.urlsafe_b64decode(x_dkv_snapshot_metadata))
            if not isinstance(metadata, dict):
                raise ValueError("snapshot metadata must be an object")
            return await group_for(shard_id).handle_install_snapshot(metadata, await request.body())
        except (ValueError, json.JSONDecodeError) as error:
            raise HTTPException(400, str(error)) from error

    @app.post("/internal/raft/{shard_id}/timeout-now")
    async def timeout_now(shard_id: int, body: dict[str, Any]) -> dict[str, Any]:
        return await group_for(shard_id).handle_timeout_now(body)

    @app.get("/internal/raft/{shard_id}/status")
    async def internal_status(shard_id: int) -> dict[str, Any]:
        return (await group_for(shard_id).status()).to_dict()

    @app.post("/internal/client/{shard_id}")
    async def internal_client(shard_id: int, body: dict[str, Any]) -> dict[str, Any]:
        try:
            return {"result": await node.execute_local(shard_id, body)}
        except Exception as error:
            raise translate_error(error) from error

    @app.put("/internal/client/{shard_id}/members/{member_id}")
    async def internal_add_member(
        shard_id: int, member_id: str, body: MemberBody
    ) -> dict[str, Any]:
        try:
            return await group_for(shard_id).add_member(member_id, body.address)
        except Exception as error:
            raise translate_error(error) from error

    @app.delete("/internal/client/{shard_id}/members/{member_id}")
    async def internal_remove_member(shard_id: int, member_id: str) -> dict[str, Any]:
        try:
            return await group_for(shard_id).remove_member(member_id)
        except Exception as error:
            raise translate_error(error) from error

    @app.put("/internal/testing/network/{peer_id}", status_code=204)
    async def block_peer(peer_id: str) -> Response:
        try:
            node.block_peer(peer_id)
        except PermissionError as error:
            raise HTTPException(404, "not found") from error
        return Response(status_code=204)

    @app.delete("/internal/testing/network/{peer_id}", status_code=204)
    async def unblock_peer(peer_id: str) -> Response:
        try:
            node.unblock_peer(peer_id)
        except PermissionError as error:
            raise HTTPException(404, "not found") from error
        return Response(status_code=204)

    return app
