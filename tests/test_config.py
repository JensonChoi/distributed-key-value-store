from pathlib import Path

from dkv.config import load_config


def test_load_example_config_for_selected_node() -> None:
    config = load_config(Path("examples/local.toml"), "n2")
    assert config.node_id == "n2"
    assert config.listen_port == 8102
    assert config.shard_count == 4
    assert config.storage.root == Path("data/n2")
