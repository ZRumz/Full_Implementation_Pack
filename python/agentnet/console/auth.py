"""Login in front of the console: trust the SSO proxy's headers, from the proxy only.

The console does not check tokens itself. A reverse proxy (oauth2-proxy in
``docker-compose.sso.yml``) signs the user in with the organisation's identity
provider and forwards ``X-Forwarded-User`` and ``X-Forwarded-Groups``. This
module accepts those headers only when the request comes from a trusted proxy
address; anyone who reaches the console directly cannot forge them.

Off by default: with no trusted proxy configured the console behaves as before.
Once a proxy is configured, a missing group list is an error at start-up, so the
console never runs with the check half-set.
"""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass, field

USER_HEADER = "X-Forwarded-User"
GROUPS_HEADER = "X-Forwarded-Groups"


class AuthConfigError(ValueError):
    pass


@dataclass(frozen=True)
class ProxyAuth:
    """Who may read the console: a trusted proxy and at least one allowed group."""

    trusted: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]
    groups: frozenset[str] = field(default_factory=frozenset)

    @classmethod
    def from_settings(cls, proxies: str, groups: str) -> ProxyAuth | None:
        """Build the check from comma-separated CIDR list and group names.

        Returns None when no proxy is configured (auth off).
        """
        if not proxies.strip():
            return None
        nets = []
        for part in proxies.split(","):
            part = part.strip()
            if not part:
                continue
            try:
                nets.append(ipaddress.ip_network(part, strict=False))
            except ValueError as e:
                raise AuthConfigError(f"trusted proxy {part!r} is not an IP or CIDR") from e
        allowed = frozenset(g.strip() for g in groups.split(",") if g.strip())
        if not allowed:
            raise AuthConfigError("CONSOLE_ALLOWED_GROUPS is required when a trusted proxy is set")
        return cls(tuple(nets), allowed)

    def trusts_peer(self, client_ip: str) -> bool:
        try:
            ip = ipaddress.ip_address(client_ip)
        except ValueError:
            return False
        return any(ip in net for net in self.trusted)

    def check(self, client_ip: str, user_header: str, groups_header: str) -> tuple[int, str | None]:
        """Return ``(status, user)``. Status 200 means allowed.

        403 if the request does not come from a trusted proxy, or the user is
        in no allowed group; 401 if the proxy sent no user.
        """
        if not self.trusts_peer(client_ip):
            return 403, None
        user = user_header.strip()
        if not user:
            return 401, None
        groups = {g.strip() for g in groups_header.split(",") if g.strip()}
        if not groups & self.groups:
            return 403, user
        return 200, user
