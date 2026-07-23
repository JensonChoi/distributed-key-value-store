from __future__ import annotations

import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx


def free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def wait_until_leader(base_url: str) -> None:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            response = httpx.get(f"{base_url}/v1/shards/0", timeout=0.2)
            if response.status_code == 200 and response.json()["role"] == "leader":
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.05)
    raise AssertionError("node did not become leader")


def start_node(config: Path, node_id: str | None = None) -> subprocess.Popen[bytes]:
    command = [sys.executable, "-m", "dkv.cli", "node", "--config", str(config)]
    if node_id is not None:
        command.extend(["--node-id", node_id])
    return subprocess.Popen(
        command,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def stop_node(process: subprocess.Popen[bytes]) -> None:
    process.terminate()
    try:
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=1)


def test_real_process_http_and_restart_recovery(tmp_path: Path) -> None:
    port = free_port()
    base_url = f"http://127.0.0.1:{port}"
    config = tmp_path / "node.toml"
    config.write_text(
        f"""
[cluster]
id = "process-test"
[node]
id = "n1"
listen_host = "127.0.0.1"
[nodes]
n1 = "{base_url}"
[shards]
0 = ["n1"]
[storage]
root = "{tmp_path.as_posix()}/data"
snapshot_entries = 100
snapshot_bytes = 1048576
[timing]
heartbeat_ms = 20
election_min_ms = 60
election_max_ms = 100
rpc_timeout_ms = 50
operation_timeout_ms = 1000
""".strip()
    )

    process = start_node(config)
    try:
        wait_until_leader(base_url)
        put = httpx.put(
            f"{base_url}/v1/kv/hello",
            json={"value": "world"},
            headers={"idempotency-key": "process-put"},
        )
        assert put.status_code == 200, put.text
        version = put.json()["version"]
        read = httpx.get(f"{base_url}/v1/kv/hello")
        assert read.json() == {"value": "world", "version": version, "shard": 0}
        stale = httpx.post(
            f"{base_url}/v1/cas/hello",
            json={"expected_version": version - 1, "value": "bad"},
            headers={"idempotency-key": "process-cas"},
        )
        assert stale.status_code == 409
    finally:
        stop_node(process)

    restarted = start_node(config)
    try:
        wait_until_leader(base_url)
        recovered = httpx.get(f"{base_url}/v1/kv/hello")
        assert recovered.status_code == 200, recovered.text
        assert recovered.json()["value"] == "world"
    finally:
        stop_node(restarted)


def wait_for_cluster_leader(base_urls: dict[str, str], timeout: float = 6) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders = []
        for node_id, base_url in base_urls.items():
            try:
                response = httpx.get(f"{base_url}/v1/shards/0", timeout=0.2)
                if response.status_code == 200 and response.json()["role"] == "leader":
                    leaders.append(node_id)
            except httpx.HTTPError:
                pass
        if len(leaders) == 1:
            return leaders[0]
        time.sleep(0.05)
    raise AssertionError("cluster did not converge on one leader")


def test_three_process_cluster_routes_and_fails_over(tmp_path: Path) -> None:
    ports = {node_id: free_port() for node_id in ("n1", "n2", "n3")}
    urls = {node_id: f"http://127.0.0.1:{port}" for node_id, port in ports.items()}
    config = tmp_path / "cluster.toml"
    config.write_text(
        f"""
[cluster]
id = "three-process-test"
[node]
id = "n1"
listen_host = "127.0.0.1"
[nodes]
n1 = "{urls["n1"]}"
n2 = "{urls["n2"]}"
n3 = "{urls["n3"]}"
[shards]
0 = ["n1", "n2", "n3"]
[storage]
root = "{tmp_path.as_posix()}/data"
snapshot_entries = 100
snapshot_bytes = 1048576
[timing]
heartbeat_ms = 30
election_min_ms = 100
election_max_ms = 180
rpc_timeout_ms = 80
operation_timeout_ms = 1500
""".strip()
    )
    processes = {node_id: start_node(config, node_id) for node_id in urls}
    try:
        leader = wait_for_cluster_leader(urls)
        follower = next(node_id for node_id in urls if node_id != leader)
        put = httpx.put(
            f"{urls[follower]}/v1/kv/routed",
            json={"value": "through-follower"},
            headers={"idempotency-key": "three-process-put"},
            timeout=3,
        )
        assert put.status_code == 200, put.text
        reader = next(node_id for node_id in urls if node_id not in (leader, follower))
        read = httpx.get(f"{urls[reader]}/v1/kv/routed", timeout=3)
        assert read.status_code == 200, read.text
        assert read.json()["value"] == "through-follower"

        stop_node(processes.pop(leader))
        survivor_urls = {node_id: url for node_id, url in urls.items() if node_id != leader}
        replacement = wait_for_cluster_leader(survivor_urls)
        failover_put = httpx.put(
            f"{urls[replacement]}/v1/kv/after-failover",
            json={"value": "available"},
            headers={"idempotency-key": "three-process-failover"},
            timeout=3,
        )
        assert failover_put.status_code == 200, failover_put.text
    finally:
        for process in processes.values():
            stop_node(process)
