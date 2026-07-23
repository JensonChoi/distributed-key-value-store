from dkv.state_machine import KeyValueStateMachine


def test_put_delete_and_deduplicate() -> None:
    machine = KeyValueStateMachine()
    put = {"operation": "put", "key": "a", "value": "one", "request_id": "request-1"}
    assert machine.apply(put, 4) == {"version": 4, "created": True}
    assert machine.apply(put, 8) == {"version": 4, "created": True}
    assert machine.get("a") is not None
    assert machine.get("a").version == 4  # type: ignore[union-attr]

    result = machine.apply({"operation": "delete", "key": "a", "request_id": "request-2"}, 9)
    assert result == {"version": 9, "deleted": True}
    assert machine.get("a") is None


def test_compare_and_set_is_versioned() -> None:
    machine = KeyValueStateMachine()
    created = machine.apply(
        {
            "operation": "cas",
            "key": "a",
            "value": "one",
            "expected_version": None,
            "request_id": "create",
        },
        3,
    )
    assert created == {"version": 3, "created": True}
    failed = machine.apply(
        {
            "operation": "cas",
            "key": "a",
            "value": "two",
            "expected_version": 2,
            "request_id": "stale",
        },
        4,
    )
    assert failed == {"error": "compare_failed", "actual_version": 3}


def test_snapshot_round_trip() -> None:
    machine = KeyValueStateMachine()
    machine.apply({"operation": "put", "key": "a", "value": "one", "request_id": "put"}, 2)
    restored = KeyValueStateMachine()
    restored.restore(machine.dump())
    assert restored.get("a") == machine.get("a")
    assert restored.apply(
        {"operation": "put", "key": "a", "value": "ignored", "request_id": "put"}, 5
    ) == {"version": 2, "created": True}
