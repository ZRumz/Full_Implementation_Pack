"""Who is asking, for the operator console (ARCH-BASELINE-002, 17.2 rule 7).

The login itself (OIDC/SSO) happens in a reverse proxy in front of the
console. The proxy signs the user in and sets a user header on each request.
This module believes that header only when the request comes from a proxy
address the operator listed. Any other client has its header ignored, so it
cannot pretend to be someone.

Roles come from an explicit file mapping user to roles. A user not in the file
gets no principal at all. With no trusted proxies configured, nobody gets in.

The console itself never checks passwords or tokens. Put it on a private
network, and make sure the proxy overwrites the user header on every request.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler
from pathlib import Path

from agentnet.rbap import Principal, Role


@dataclass(frozen=True)
class ProxyIdentity:
    trusted_proxies: frozenset[str] = frozenset()
    roles: Mapping[str, frozenset[Role]] = field(default_factory=dict)
    user_header: str = "X-Auth-User"

    def __post_init__(self) -> None:
        if not self.user_header or not self.user_header.isascii():
            raise ValueError("user_header must be a non-empty ASCII header name")

    def __call__(self, handler: BaseHTTPRequestHandler) -> Principal | None:
        if handler.client_address[0] not in self.trusted_proxies:
            return None
        user = (handler.headers.get(self.user_header) or "").strip()
        if not user:
            return None
        granted = self.roles.get(user)
        if not granted:
            return None
        return Principal(user, frozenset(granted))


def load_roles(path: Path) -> dict[str, frozenset[Role]]:
    """Read ``{"user": ["approver", ...]}``. An unknown role name is an error,
    not a silent drop, so a typo cannot quietly grant or deny access."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("roles file must be a JSON object of user -> role list")
    out: dict[str, frozenset[Role]] = {}
    for user, names in raw.items():
        if not isinstance(names, list):
            raise ValueError(f"roles for {user!r} must be a list")
        try:
            out[str(user)] = frozenset(Role(n) for n in names)
        except ValueError as e:
            raise ValueError(f"unknown role for {user!r}: {e}") from e
    return out
