from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

Role = Literal["follower", "candidate", "leader"]


@dataclass(frozen=True, slots=True)
class LogEntry:
    index: int
    term: int
    kind: str
    payload: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "index": self.index,
            "term": self.term,
            "kind": self.kind,
            "payload": self.payload,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> LogEntry:
        payload = raw.get("payload", {})
        if not isinstance(payload, dict):
            raise ValueError("log entry payload must be an object")
        return cls(
            index=int(raw["index"]),
            term=int(raw["term"]),
            kind=str(raw["kind"]),
            payload=payload,
        )


@dataclass(slots=True)
class Membership:
    voters: set[str]
    learners: set[str]
    addresses: dict[str, str]
    joint_old: set[str] | None = None
    joint_new: set[str] | None = None

    def copy(self) -> Membership:
        return Membership(
            voters=set(self.voters),
            learners=set(self.learners),
            addresses=dict(self.addresses),
            joint_old=None if self.joint_old is None else set(self.joint_old),
            joint_new=None if self.joint_new is None else set(self.joint_new),
        )

    def all_replicas(self) -> set[str]:
        result = self.voters | self.learners
        if self.joint_old is not None:
            result |= self.joint_old
        if self.joint_new is not None:
            result |= self.joint_new
        return result

    @staticmethod
    def _majority(voters: set[str], acknowledgements: set[str]) -> bool:
        return len(voters & acknowledgements) >= len(voters) // 2 + 1

    def has_quorum(self, acknowledgements: set[str]) -> bool:
        if self.joint_old is not None and self.joint_new is not None:
            return self._majority(self.joint_old, acknowledgements) and self._majority(
                self.joint_new, acknowledgements
            )
        return self._majority(self.voters, acknowledgements)

    def to_dict(self) -> dict[str, Any]:
        return {
            "voters": sorted(self.voters),
            "learners": sorted(self.learners),
            "addresses": self.addresses,
            "joint_old": None if self.joint_old is None else sorted(self.joint_old),
            "joint_new": None if self.joint_new is None else sorted(self.joint_new),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Membership:
        old = raw.get("joint_old")
        new = raw.get("joint_new")
        return cls(
            voters=set(raw.get("voters", [])),
            learners=set(raw.get("learners", [])),
            addresses={str(k): str(v) for k, v in raw.get("addresses", {}).items()},
            joint_old=None if old is None else set(old),
            joint_new=None if new is None else set(new),
        )
