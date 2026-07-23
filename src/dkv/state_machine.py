from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class CompareFailed(Exception):
    def __init__(self, actual_version: int | None) -> None:
        super().__init__("compare-and-set version mismatch")
        self.actual_version = actual_version


@dataclass(frozen=True, slots=True)
class ValueRecord:
    value: str
    version: int


class KeyValueStateMachine:
    def __init__(self) -> None:
        self._values: dict[str, ValueRecord] = {}
        self._dedup: dict[str, dict[str, Any]] = {}

    def get(self, key: str) -> ValueRecord | None:
        return self._values.get(key)

    def apply(self, command: dict[str, Any], index: int) -> dict[str, Any]:
        request_id = str(command["request_id"])
        previous = self._dedup.get(request_id)
        if previous is not None:
            return previous

        operation = str(command["operation"])
        key = str(command["key"])
        current = self._values.get(key)
        if operation == "put":
            self._values[key] = ValueRecord(str(command["value"]), index)
            result: dict[str, Any] = {"version": index, "created": current is None}
        elif operation == "delete":
            existed = self._values.pop(key, None) is not None
            result = {"version": index, "deleted": existed}
        elif operation == "cas":
            expected = command.get("expected_version")
            actual = None if current is None else current.version
            if expected != actual:
                result = {"error": "compare_failed", "actual_version": actual}
            else:
                self._values[key] = ValueRecord(str(command["value"]), index)
                result = {"version": index, "created": current is None}
        else:
            raise ValueError(f"unknown operation {operation!r}")
        self._dedup[request_id] = result
        return result

    def dump(self) -> dict[str, Any]:
        return {
            "values": {
                key: {"value": record.value, "version": record.version}
                for key, record in self._values.items()
            },
            "dedup": self._dedup,
        }

    def restore(self, raw: dict[str, Any]) -> None:
        values = raw.get("values", {})
        self._values = {
            str(key): ValueRecord(str(value["value"]), int(value["version"]))
            for key, value in values.items()
        }
        self._dedup = {
            str(request_id): dict(result) for request_id, result in raw.get("dedup", {}).items()
        }
