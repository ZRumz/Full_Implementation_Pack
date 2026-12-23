from __future__ import annotations

import os
import pathlib
import socket
import subprocess
import threading
import time

import pytest

from agentnet import ChainMetrics, Coordinator, Policy, SetFeeFloor
from agentnet.net import NodeClient, ObserverAdapter, ProtocolError, encode_frame, read_frame

METRICS = {
    "height": 4,
    "tip_hash": "00" * 32,
    "tip_timestamp_ms": 1,
    "mempool_size": 90,
    "mempool_capacity": 100,
    "fee_floor": 2,
    "max_block_txs": 10,
    "validators": ["11" * 32],
    "next_proposer": "11" * 32,
    "blocks_by_proposer": {"11" * 32: 4},
    "total_supply": "100000000000000000000",
}


def _fake_node(reply_frames: list[bytes]) -> tuple[str, int]:
    srv = socket.create_server(("127.0.0.1", 0))
    host, port = srv.getsockname()

    def serve() -> None:
        conn, _ = srv.accept()
        with conn, srv:
            assert read_frame(conn) == {"type": "get_metrics"}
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


def test_client_rejects_oversized_frame():
    host, port = _fake_node([(2**31).to_bytes(4, "big")])
    with pytest.raises(ProtocolError, match="exceeds"):
        NodeClient(host, port).metrics()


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
    assert "advisory mode" in (entry.error or "")


NODE_BIN = pathlib.Path(__file__).resolve().parents[2] / "target" / "debug" / "agentnet-node"


@pytest.mark.skipif(not NODE_BIN.exists(), reason="build with: cargo build -p chain-node")
def test_live_single_validator_node():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = subprocess.Popen(
        [
            str(NODE_BIN),
            "--listen",
            f"127.0.0.1:{port}",
            "--validators",
            "v0",
            "--key",
            "v0",
            "--slot-ms",
            "50",
            "--metrics-every",
            "0",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={**os.environ, "RUST_LOG": "warn"},
    )
    try:
        client = NodeClient("127.0.0.1", port, timeout=2)
        deadline = time.monotonic() + 15
        height = 0
        while time.monotonic() < deadline:
            try:
                height = client.metrics().height
                if height >= 3:
                    break
            except OSError:
                pass
            time.sleep(0.1)
        assert height >= 3
    finally:
        proc.terminate()
        proc.wait(timeout=10)
