"""Talk to a running ``agentnet-node`` over its peer protocol.

Frames are a 4-byte big-endian length followed by a JSON message tagged with
``"type"``. Monitoring clients may send the read-only requests
``get_metrics``, ``get_node_info`` and ``get_blocks`` without joining as a
peer.
"""

from __future__ import annotations

import hashlib
import json
import socket
import struct
from dataclasses import dataclass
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


@dataclass(frozen=True)
class NodeInfo:
    """What one node says about itself, mirroring ``chain_node::NodeInfo``.

    It describes that node only; nothing in it has gone through consensus.
    """

    protocol_version: int
    genesis: str
    validator: str | None
    peers: tuple[str, ...]
    best_peer_height: int
    slot_ms: int
    started_ms: int

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> NodeInfo:
        validator = d.get("validator")
        return cls(
            protocol_version=int(d["protocol_version"]),
            genesis=str(d["genesis"]),
            validator=None if validator is None else str(validator),
            peers=tuple(str(p) for p in d["peers"]),
            best_peer_height=int(d["best_peer_height"]),
            slot_ms=int(d["slot_ms"]),
            started_ms=int(d["started_ms"]),
        )


def block_hash(header: dict[str, Any]) -> str:
    """Hash of a block header, as ``chain_core::BlockHeader::hash`` computes it."""
    data = b"".join(
        [
            b"agentnet/block/v1",
            int(header["height"]).to_bytes(8, "big"),
            bytes.fromhex(header["parent"]),
            int(header["timestamp_ms"]).to_bytes(8, "big"),
            bytes.fromhex(header["tx_root"]),
            bytes.fromhex(header["proposer"]),
        ]
    )
    return hashlib.sha256(data).hexdigest()


class NodeClient:
    """Read-only client for one node. It never joins the network as a peer."""

    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.address = (host, port)
        self.timeout = timeout

    def _request(self, msg: dict[str, Any], reply_type: str) -> dict[str, Any]:
        with socket.create_connection(self.address, timeout=self.timeout) as sock:
            sock.sendall(encode_frame(msg))
            # The node opens with its own Hello; skip anything before the reply.
            for _ in range(8):
                reply = read_frame(sock)
                if reply["type"] == reply_type:
                    return reply
        raise ProtocolError(f"node did not answer with {reply_type}")

    def metrics(self) -> ChainMetrics:
        return ChainMetrics.from_dict(self._request({"type": "get_metrics"}, "metrics")["metrics"])

    def node_info(self) -> NodeInfo:
        return NodeInfo.from_dict(self._request({"type": "get_node_info"}, "node_info")["info"])

    def blocks(self, start: int, limit: int) -> list[dict[str, Any]]:
        """Blocks from height ``start``, at most ``limit`` (the node caps it at 128)."""
        reply = self._request({"type": "get_blocks", "from": start, "limit": limit}, "blocks")
        blocks = reply["blocks"]
        if not isinstance(blocks, list):
            raise ProtocolError("malformed blocks reply")
        return blocks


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
