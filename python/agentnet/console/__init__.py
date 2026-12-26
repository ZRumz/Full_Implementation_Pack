"""Operator console for an agentnet network (ARCH-BASELINE-002, section 17).

A read-only web console. It reads nodes over the read-only requests of the
peer protocol, runs the agents in advisory mode, raises incidents from what
it reads, and serves one page plus a JSON read API. It holds no keys and has
no route that writes to a node.

    python -m agentnet.console --nodes 127.0.0.1:7000-7002 --listen 127.0.0.1:8080
"""

from agentnet.console.state import (
    Approvals,
    Collector,
    ConsoleConfig,
    NodeTarget,
    parse_nodes,
)

__all__ = ["Approvals", "Collector", "ConsoleConfig", "NodeTarget", "parse_nodes"]
