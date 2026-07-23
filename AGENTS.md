# Repository Guidelines

## Project Structure & Module Organization

Application code lives in `src/dkv/`. Keep consensus behavior in `raft.py`,
durability in `storage.py`, HTTP endpoints in `api.py`, and routing in
`node.py`. Shared configuration and models belong in `config.py` and `model.py`.

Tests live in `tests/` and mirror the relevant subsystem: for example,
`test_storage.py`, `test_raft.py`, and `test_process.py`. Runnable TOML
configurations are under `examples/`. Container definitions are in
`Dockerfile` and `compose.yaml`.

## Architecture Overview

Each key maps to a fixed shard using SHA-256. Every shard is an independent
Raft group with its own leader, WAL, snapshot, and state machine.
Preserve Raft safety properties when changing persistence, elections,
membership, or commit logic. Public API requests may enter through any node
and are forwarded to the appropriate shard leader.

## Build, Test, and Development Commands

- `uv sync`: install Python 3.12 and all development dependencies.
- `uv run pytest`: run unit and real-process integration tests.
- `uv run ruff check .`: lint the repository.
- `uv run ruff format --check .`: verify formatting.
- `uv run mypy`: run strict type checking.
- `uv build`: produce the source distribution and wheel.
- `uv run dkv node --config examples/local.toml --node-id n1`: start a local
  node. Run `n2` and `n3` in separate terminals for a cluster.

## Coding Style & Naming Conventions

Use four-space indentation, complete type annotations, and Python 3.12 syntax.
Ruff controls formatting and linting; mypy runs in strict mode. Use
`snake_case` for functions and modules, `PascalCase` for classes, and explicit
names for consensus state such as `commit_index` or `current_term`. Keep
network and disk side effects behind focused interfaces.

## Testing Guidelines

Use pytest and pytest-asyncio. Name files `test_<subsystem>.py` and tests
`test_<behavior>`. Add deterministic tests for protocol logic and process tests
for HTTP, recovery, or failover behavior. Every bug fix should include a
regression test. There is no numeric coverage threshold; exercise every
affected safety path.

## Commit & Pull Request Guidelines

Use concise, imperative commit subjects, matching the existing history (for
example, `Implement distributed Raft key-value store`). Keep commits focused.
Pull requests should explain behavior changes, safety implications, tests run,
and configuration or API changes. Link relevant issues; include request/response
examples for API changes instead of screenshots.

## Security & Configuration

Never commit runtime data, WALs, snapshots, credentials, or private endpoints.
Internal and administrative APIs are unauthenticated and must remain on trusted
teaching networks. Enable `test_mode` only in isolated test environments.
