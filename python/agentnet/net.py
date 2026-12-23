"""Talk to a running ``agentnet-node`` over its peer protocol.

Frames are a 4-byte big-endian length followed by a JSON message tagged with
``"type"``. Clients may read metrics and submit signed votes without joining
as a peer.
"""

from __future__ import annotations

import json
import socket
import struct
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


class NodeClient:
    """Client for one node: read metrics, submit signed votes."""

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
