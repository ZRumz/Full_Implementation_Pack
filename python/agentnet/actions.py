from __future__ import annotations

from dataclasses import dataclass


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


Action = SetFeeFloor | RemoveValidator | AddValidator
"""Everything an agent may propose. Adding a kind here means adding a rule
for it in :class:`agentnet.policy.Policy` too: unknown kinds are rejected."""
