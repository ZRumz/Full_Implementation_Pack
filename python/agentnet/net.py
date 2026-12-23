"""Talk to a running ``agentnet-node`` over its peer protocol.

Frames are a 4-byte big-endian length followed by a JSON message tagged with
``"type"``. Monitoring clients may send ``get_metrics`` without joining as a
peer.
"""

from __future__ import annotations

import json
import socket
import struct
from typing import Any

from agentnet.actions import Action
from agentnet.metrics import ChainMetrics

MAX_FRAME_BYTES = 4 * 1024 * 1024


class ProtocolError(RuntimeError):
    pass


def encode_frame(msg: dict[str, Any]) -> bytes:
    body = json.dumps(msg, separators=(",", ":")).encode()
    if len(body) > MAX_FRAME_BYTES:
        raise ProtocolError("message too large")
    return struct.pack(">I", len(body)) + body


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ProtocolError("connection closed")
        buf.extend(chunk)
    return bytes(buf)


def read_frame(sock: socket.socket) -> dict[str, Any]:
    (length,) = struct.unpack(">I", _recv_exact(sock, 4))
    if length > MAX_FRAME_BYTES:
        raise ProtocolError(f"frame of {length} bytes exceeds the limit")
    msg = json.loads(_recv_exact(sock, length))
    if not isinstance(msg, dict) or "type" not in msg:
        raise ProtocolError("malformed message")
    return msg


class NodeClient:
    """Read-only client for one node."""

    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.address = (host, port)
        self.timeout = timeout

    def metrics(self) -> ChainMetrics:
        with socket.create_connection(self.address, timeout=self.timeout) as sock:
            sock.sendall(encode_frame({"type": "get_metrics"}))
            # The node opens with its own Hello; skip anything before Metrics.
            for _ in range(8):
                msg = read_frame(sock)
                if msg["type"] == "metrics":
                    return ChainMetrics.from_dict(msg["metrics"])
        raise ProtocolError("node did not answer with metrics")


class ObserverAdapter:
    """Chain adapter for a live network, in advisory mode.

    Agents and the policy run as usual against live metrics, but approved
    actions are not applied: a governance change made on one node only would
    split the validator schedule across the network. The coordinator records
    each approved action with this error, so the audit log shows what the
    agents would have done.
    """

    def __init__(self, client: NodeClient) -> None:
        self.client = client

    def metrics(self) -> ChainMetrics:
        return self.client.metrics()

    def apply(self, action: Action) -> None:
        raise NotImplementedError("advisory mode: network-wide governance is not implemented yet")
