"""Talk to a running ``agentnet-node`` over its peer protocol.

Frames are a 4-byte big-endian length followed by a JSON message tagged with
``"type"``. Clients may read metrics, node info and blocks, and submit
signed votes, without joining as a peer.
"""

from __future__ import annotations

import hashlib
import json
import socket
import struct
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from agentnet.actions import Action
from agentnet.adapter import VoteCaster
from agentnet.metrics import ChainMetrics

if TYPE_CHECKING:
    from agentnet._chain import Keypair

MAX_FRAME_BYTES = 4 * 1024 * 1024


class ProtocolError(RuntimeError):
    pass


class SubmissionRejected(RuntimeError):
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
    #: How many peers completed the handshake; the node does not give
    #: their addresses.
    peer_count: int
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
            peer_count=int(d["peer_count"]),
            best_peer_height=int(d["best_peer_height"]),
            slot_ms=int(d["slot_ms"]),
            started_ms=int(d["started_ms"]),
        )


def block_hash(header: dict[str, Any]) -> str:
    """Hash of a block header, as ``chain_core::BlockHeader::hash`` computes it."""
    data = b"".join(
        [
            b"agentnet/block/v2",
            int(header["height"]).to_bytes(8, "big"),
            bytes.fromhex(header["parent"]),
            int(header["slot"]).to_bytes(8, "big"),
            int(header["timestamp_ms"]).to_bytes(8, "big"),
            bytes.fromhex(header["tx_root"]),
            bytes.fromhex(header["gov_root"]),
            bytes.fromhex(header["proposer"]),
        ]
    )
    return hashlib.sha256(data).hexdigest()


class NodeClient:
    """Client for one node: read metrics, node info and blocks, submit
    signed votes. It never joins the network as a peer."""

    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.address = (host, port)
        self.timeout = timeout

    def _request(self, msg: dict[str, Any], answers: set[str]) -> dict[str, Any]:
        with socket.create_connection(self.address, timeout=self.timeout) as sock:
            sock.sendall(encode_frame(msg))
            # The node opens with its own Hello; skip anything that is not
            # an answer.
            for _ in range(8):
                reply = read_frame(sock)
                if reply["type"] in answers:
                    return reply
        raise ProtocolError(f"node did not answer {msg['type']}")

    def metrics(self) -> ChainMetrics:
        reply = self._request({"type": "get_metrics"}, {"metrics"})
        return ChainMetrics.from_dict(reply["metrics"])

    def node_info(self) -> NodeInfo:
        reply = self._request({"type": "get_node_info"}, {"node_info"})
        return NodeInfo.from_dict(reply["info"])

    def blocks(self, start: int, limit: int) -> list[dict[str, Any]]:
        """Blocks from height ``start``, at most ``limit`` (the node caps it at 128)."""
        reply = self._request({"type": "get_blocks", "from": start, "limit": limit}, {"blocks"})
        blocks = reply["blocks"]
        if not isinstance(blocks, list):
            raise ProtocolError("malformed blocks reply")
        return blocks

    def submit_vote(self, vote_json: str) -> str:
        """Submit a vote signed with ``agentnet._chain.sign_vote``. Returns
        the vote id; raises :class:`SubmissionRejected` if the node refuses
        it."""
        reply = self._request(
            {"type": "submit_vote", "vote": json.loads(vote_json)}, {"submitted", "rejected"}
        )
        if reply["type"] == "rejected":
            raise SubmissionRejected(reply.get("reason", ""))
        return str(reply["id"])


class NodeVotingAdapter(VoteCaster):
    """Agents of one validator acting on a live network: approved actions
    become that validator's signed votes, submitted to its node and gossiped
    from there."""

    def __init__(self, client: NodeClient, voter: Keypair, ttl_blocks: int = 20) -> None:
        super().__init__(ttl_blocks)
        self.client = client
        self.voter = voter

    def metrics(self) -> ChainMetrics:
        return self.client.metrics()

    def _height(self) -> int:
        return self.client.metrics().height

    def _submit(self, action_json: str, expires_at: int) -> None:
        from agentnet._chain import sign_vote

        self.client.submit_vote(sign_vote(self.voter, action_json, expires_at))


class ObserverAdapter:
    """Chain adapter for a node that is not a validator: agents and the
    policy run on live metrics, but approved actions are only logged, since
    only validators' votes count."""

    def __init__(self, client: NodeClient) -> None:
        self.client = client

    def metrics(self) -> ChainMetrics:
        return self.client.metrics()

    def apply(self, action: Action) -> None:
        raise NotImplementedError("observer mode: only validators can vote")
