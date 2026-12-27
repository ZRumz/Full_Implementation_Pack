from __future__ import annotations

import json
import os
import pathlib
import socket
import subprocess
import threading
import time

import pytest

from agentnet import ChainMetrics, Coordinator, Policy, RemoveValidator, SetFeeFloor
from agentnet.net import (
    NodeClient,
    ObserverAdapter,
    ProtocolError,
    SubmissionRejected,
    encode_frame,
    read_frame,
)

METRICS = {
    "height": 4,
    "tip_hash": "00" * 32,
    "tip_slot": 7,
    "tip_timestamp_ms": 7000,
    "slot_ms": 1000,
    "mempool_size": 90,
    "mempool_capacity": 100,
    "pending_votes": 1,
    "fee_floor": 2,
    "max_block_txs": 10,
    "validators": ["11" * 32],
    "blocks_by_proposer": {"11" * 32: 4},
    "missed_in_a_row": {"11" * 32: 0},
    "pending_proposals": [
        {
            "action": {"kind": "set_fee_floor", "floor": 3},
            "voters": ["11" * 32],
            "votes_needed": 1,
        }
    ],
    "governance_events": [
        {
            "height": 3,
            "action": {"kind": "remove_validator", "address": "22" * 32},
            "voters": ["11" * 32],
            "enacted": True,
            "error": None,
        }
    ],
    "total_supply": "100000000000000000000",
}


def _fake_node(reply_frames: list[bytes], expect: str = "get_metrics") -> tuple[str, int]:
    srv = socket.create_server(("127.0.0.1", 0))
    host, port = srv.getsockname()

    def serve() -> None:
        conn, _ = srv.accept()
        with conn, srv:
            assert read_frame(conn)["type"] == expect
            for f in reply_frames:
                conn.sendall(f)

    threading.Thread(target=serve, daemon=True).start()
    return host, port


def test_client_skips_hello_and_parses_metrics():
    hello = encode_frame({"type": "hello", "version": 1, "genesis": "00" * 32, "height": 4})
    host, port = _fake_node([hello, encode_frame({"type": "metrics", "metrics": METRICS})])
    m = NodeClient(host, port).metrics()
    assert m.height == 4
    assert m.total_supply == 10**20
    assert m.pending_proposals[0].action == SetFeeFloor(3)
    assert m.governance_events[0].action == RemoveValidator("22" * 32)


def test_client_rejects_oversized_frame():
    host, port = _fake_node([(2**31).to_bytes(4, "big")])
    with pytest.raises(ProtocolError, match="exceeds"):
        NodeClient(host, port).metrics()


def test_submit_vote_reports_rejection():
    ok = _fake_node([encode_frame({"type": "submitted", "id": "ab" * 32})], "submit_vote")
    assert NodeClient(*ok).submit_vote('{"x": 1}') == "ab" * 32
    bad = _fake_node([encode_frame({"type": "rejected", "reason": "nope"})], "submit_vote")
    with pytest.raises(SubmissionRejected, match="nope"):
        NodeClient(*bad).submit_vote('{"x": 1}')


def test_observer_mode_records_but_does_not_apply():
    class StubClient:
        def metrics(self) -> ChainMetrics:
            return ChainMetrics.from_dict(METRICS)

    class Raise:
        name = "raise"

        def observe(self, metrics, now_ms):
            return [SetFeeFloor(3)]

    c = Coordinator(ObserverAdapter(StubClient()), [Raise()], Policy())  # type: ignore[arg-type]
    (entry,) = c.step(0)
    assert entry.decision.approved and not entry.applied
    assert "observer mode" in (entry.error or "")


NODE_BIN = pathlib.Path(__file__).resolve().parents[2] / "target" / "debug" / "agentnet-node"


@pytest.mark.skipif(not NODE_BIN.exists(), reason="build with: cargo build -p chain-node")
def test_live_nodes_enact_a_vote_from_python_agents(tmp_path):
    """Agents hold no key: each node signs its own vote for their proposal."""
    from nodekeys import make_keys

    from agentnet.net import NodeProposalAdapter

    addrs = make_keys(tmp_path, ["v0", "v1"])
    token = "a-test-agent-token-0123"
    token_file = tmp_path / "agent.token"
    token_file.write_text(token)
    token_file.chmod(0o600)

    ports = []
    for _ in range(2):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            ports.append(s.getsockname()[1])
    common = [
        "--agent-token-file",
        str(token_file),
        "--min-validators",
        "1",
        "--validators-file",
        str(tmp_path / "validators.txt"),
        "--slot-ms",
        "100",
        "--metrics-every",
        "0",
    ]
    procs = [
        subprocess.Popen(
            [
                str(NODE_BIN),
                "--listen",
                f"127.0.0.1:{ports[0]}",
                "--key-file",
                str(tmp_path / "v0.key"),
                *common,
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env={**os.environ, "RUST_LOG": "warn"},
        ),
        subprocess.Popen(
            [
                str(NODE_BIN),
                "--listen",
                f"127.0.0.1:{ports[1]}",
                "--key-file",
                str(tmp_path / "v1.key"),
                "--peer",
                f"127.0.0.1:{ports[0]}",
                *common,
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env={**os.environ, "RUST_LOG": "warn"},
        ),
    ]
    try:
        clients = [NodeClient("127.0.0.1", p, timeout=2) for p in ports]

        def wait(cond, what):
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                try:
                    if cond():
                        return
                except OSError:
                    pass
                time.sleep(0.1)
            raise AssertionError(f"timed out waiting for {what}")

        wait(lambda: all(c.metrics().height >= 3 for c in clients), "blocks")

        class RaiseFee:
            name = "fee"

            def observe(self, metrics, now_ms):
                return [SetFeeFloor(2)]

        for client in clients:
            entries = Coordinator(NodeProposalAdapter(client, token), [RaiseFee()], Policy()).step(
                0
            )
            assert all(e.applied for e in entries)
        wait(lambda: all(c.metrics().fee_floor == 2 for c in clients), "enactment")
        last = clients[0].metrics().governance_events[-1]
        heights = {c.metrics().governance_events[-1].height for c in clients}
        assert len(heights) == 1, "enacted at the same height on both nodes"
        assert set(last.voters) == {addrs["v0"], addrs["v1"]}, "the nodes' own keys voted"

        # a wrong token is refused
        with pytest.raises(SubmissionRejected, match="unauthorized"):
            clients[0].propose("not-the-token-at-all", '{"kind":"set_fee_floor","floor":3}', 99)
        # removing a validator needs a human approval; the node refuses it
        action = json.dumps({"kind": "remove_validator", "address": addrs["v1"]})
        with pytest.raises(SubmissionRejected, match="human approval"):
            clients[0].propose(token, action, clients[0].metrics().height + 20)
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait(timeout=10)
