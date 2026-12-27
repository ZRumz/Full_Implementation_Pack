from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class SetFeeFloor:
    floor: int
    reason: str = ""


@dataclass(frozen=True)
class RemoveValidator:
    address: str
    reason: str = ""


@dataclass(frozen=True)
class AddValidator:
    address: str
    reason: str = ""


@dataclass(frozen=True)
class AllowValidator:
    """Put an address on the on-chain allowlist that ``AddValidator`` checks.
    Only a human operator may propose it; the policy refuses it from agents."""

    address: str
    reason: str = ""


@dataclass(frozen=True)
class DisallowValidator:
    """Take an address off the on-chain allowlist."""

    address: str
    reason: str = ""


Action = SetFeeFloor | RemoveValidator | AddValidator | AllowValidator | DisallowValidator
"""Every governance action. Adding a kind here means adding a rule for it in
:class:`agentnet.policy.Policy` and a case in the Rust ``GovAction`` too:
unknown kinds are rejected."""


def action_to_dict(action: Action) -> dict[str, Any]:
    """The on-chain form of an action (``GovAction`` in Rust). The reason is
    not part of it: votes for the same change count together whatever
    reason each voter gave."""
    if isinstance(action, SetFeeFloor):
        return {"kind": "set_fee_floor", "floor": action.floor}
    if isinstance(action, RemoveValidator):
        return {"kind": "remove_validator", "address": action.address}
    if isinstance(action, AddValidator):
        return {"kind": "add_validator", "address": action.address}
    if isinstance(action, AllowValidator):
        return {"kind": "allow_validator", "address": action.address}
    if isinstance(action, DisallowValidator):
        return {"kind": "disallow_validator", "address": action.address}
    raise TypeError(f"unsupported action {action!r}")


def action_from_dict(d: dict[str, Any]) -> Action:
    kind = d.get("kind")
    if kind == "set_fee_floor":
        return SetFeeFloor(int(d["floor"]))
    if kind == "remove_validator":
        return RemoveValidator(str(d["address"]))
    if kind == "add_validator":
        return AddValidator(str(d["address"]))
    if kind == "allow_validator":
        return AllowValidator(str(d["address"]))
    if kind == "disallow_validator":
        return DisallowValidator(str(d["address"]))
    raise ValueError(f"unknown governance action kind {kind!r}")
