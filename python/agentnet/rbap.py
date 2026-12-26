"""Role-based access for the operator console (ARCH-BASELINE-002, 6.2).

Default deny: a principal may do only what one of its roles grants. Unknown
roles grant nothing. Separation of duties (a requester cannot approve their
own request) is enforced by :mod:`agentnet.action_token`, not here, because it
depends on the object being acted on.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class Permission(str, Enum):
    READ = "read"
    REQUEST = "request"
    APPROVE = "approve"
    REVOKE = "revoke"


class Role(str, Enum):
    VIEWER = "viewer"
    REQUESTER = "requester"
    APPROVER = "approver"


ROLE_PERMISSIONS: dict[Role, frozenset[Permission]] = {
    Role.VIEWER: frozenset({Permission.READ}),
    Role.REQUESTER: frozenset({Permission.READ, Permission.REQUEST}),
    Role.APPROVER: frozenset({Permission.READ, Permission.APPROVE, Permission.REVOKE}),
}


class PermissionDenied(PermissionError):
    """Raised when a principal lacks the permission an operation needs."""


@dataclass(frozen=True)
class Principal:
    """A human or service identity with a fixed set of roles."""

    id: str
    roles: frozenset[Role]

    def __post_init__(self) -> None:
        if not self.id:
            raise ValueError("principal id must not be empty")

    def permissions(self) -> frozenset[Permission]:
        granted: set[Permission] = set()
        for role in self.roles:
            granted |= ROLE_PERMISSIONS.get(role, frozenset())
        return frozenset(granted)

    def can(self, permission: Permission) -> bool:
        return permission in self.permissions()


def require(principal: Principal, permission: Permission) -> None:
    """Raise :class:`PermissionDenied` unless the principal holds ``permission``."""
    if not principal.can(permission):
        raise PermissionDenied(f"{principal.id!r} lacks {permission.value!r}")
