from __future__ import annotations

import argparse
from pathlib import Path

import uvicorn

from dkv.api import create_app
from dkv.config import load_config
from dkv.node import DistributedNode


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dkv", description="Distributed key-value store")
    subparsers = parser.add_subparsers(dest="command", required=True)
    node = subparsers.add_parser("node", help="run a storage node")
    node.add_argument("--config", type=Path, required=True)
    node.add_argument("--node-id")
    return parser


def main() -> None:
    arguments = build_parser().parse_args()
    if arguments.command == "node":
        config = load_config(arguments.config, arguments.node_id)
        app = create_app(DistributedNode(config))
        uvicorn.run(
            app,
            host=config.listen_host,
            port=config.listen_port,
            log_level="info",
        )


if __name__ == "__main__":
    main()
