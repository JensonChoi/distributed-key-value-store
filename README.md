# Distributed KV

Distributed KV is a small, inspectable key-value store for learning how real
distributed storage systems work. It runs independent Raft groups for a fixed
set of hash shards and exposes a JSON HTTP API from every node.

It is intentionally a teaching system, not a production database. The code
favors explicit state transitions and on-disk formats over framework magic.

## Features

- Raft leader election, replicated logs, and current-term commit safety
- Linearizable leader reads confirmed by a quorum
- CRC-protected write-ahead log with crash-tail recovery
- Atomic checksummed snapshots and follower snapshot installation
- Independent hash shards with request forwarding from any node
- Learner catch-up and joint-consensus voter changes
- Idempotent `PUT`, `DELETE`, and compare-and-set commands
- Test-only network controls for exercising real process partitions

## Quick start

Install Python 3.12 and dependencies through `uv`:

```console
uv sync
```

Start three terminals using the included local configuration:

```console
uv run dkv node --config examples/local.toml --node-id n1
uv run dkv node --config examples/local.toml --node-id n2
uv run dkv node --config examples/local.toml --node-id n3
```

After an election (normally under one second), any node can accept a request:

```console
curl -X PUT http://127.0.0.1:8101/v1/kv/greeting \
  -H 'content-type: application/json' \
  -H 'idempotency-key: demo-put-1' \
  -d '{"value":"hello"}'

curl http://127.0.0.1:8102/v1/kv/greeting

curl -X POST http://127.0.0.1:8103/v1/cas/greeting \
  -H 'content-type: application/json' \
  -H 'idempotency-key: demo-cas-1' \
  -d '{"expected_version":2,"value":"hello again"}'
```

Versions are Raft log indexes and therefore increase independently within each
shard. Inspect topology and consensus state at `/v1/cluster` or
`/v1/shards/{id}`.

## Data API

| Method | Path | Body | Behavior |
| --- | --- | --- | --- |
| `PUT` | `/v1/kv/{key}` | `{"value":"..."}` | Create or replace a value |
| `GET` | `/v1/kv/{key}` | — | Linearizable read; `404` if absent |
| `DELETE` | `/v1/kv/{key}` | — | Delete if present |
| `POST` | `/v1/cas/{key}` | `{"expected_version":N,"value":"..."}` | Replace only at version `N` |

For compare-and-create, set `expected_version` to `null`. A failed comparison
returns `409` with the actual version. Mutations accept an `Idempotency-Key`
header. The server creates one when omitted, but clients must supply a stable
key to retry safely after losing a response.

Keys must be non-empty UTF-8 strings of at most 1 KiB. Values are UTF-8 strings
of at most 1 MiB.

## Architecture

Keys map to `SHA-256(key) mod shard_count`. Every shard is a separate Raft
group with its own leader, log, membership, snapshot, and state machine. A node
that receives a client request calculates the shard and forwards the operation
directly to a known replica when it is not the leader.

Leaders persist each entry before replication and acknowledge a mutation only
after a voter quorum stores it and the local state machine applies it. Reads
contact a quorum in the current term before consulting the local state.
Followers reject inconsistent log prefixes, truncate only uncommitted
conflicts, and install snapshots when their required prefix has been compacted.

The WAL uses:

```text
4-byte payload length | canonical JSON payload | 4-byte CRC32
```

An incomplete final frame is truncated during recovery. A checksum error in a
complete frame stops startup instead of guessing. Snapshots contain state,
deduplication results, included index/term, and membership, wrapped in a
checksum and installed with atomic rename.

## Membership

Add a running node to a shard:

```console
curl -X PUT http://127.0.0.1:8101/v1/shards/0/members/n4 \
  -H 'content-type: application/json' \
  -d '{"address":"http://127.0.0.1:8104"}'
```

The leader first commits `n4` as a non-voting learner, waits for it to catch up,
then commits an old-plus-new joint configuration and the final configuration.
Removal follows the same overlapping-quorum rule. Removing the leader triggers
a leadership transfer; the next leader finalizes a committed joint transition.
Only one change per shard may be active.

All prospective nodes need the same cluster ID and shard count. Each process
hosts dormant shard groups so it can become a learner without restarting.

## Failure model and limits

The store handles process crashes, restarts, message loss/delay, and network
partitions as long as a voter majority remains connected. It does not handle
Byzantine peers or automatically repair corrupted durable media.

The shard count never changes after bootstrap. Replica placement may change,
but automatic rebalancing and cross-shard migration are out of scope. There are
no cross-shard transactions, scans, TTLs, RESP protocol, authentication, or
TLS. Internal and administrative APIs must only be exposed on a trusted
teaching network.

## Development

```console
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
```

The deterministic tests exercise Raft through an in-memory transport. API tests
exercise the ASGI application, and process integration tests can use the
test-mode peer controls to create directed partitions. Test mode must never be
enabled on an untrusted network.
