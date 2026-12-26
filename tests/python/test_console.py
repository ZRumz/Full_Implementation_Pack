"""Tests for the read-only operator console (``agentnet.console``)."""

from __future__ import annotations

import json
import os
import pathlib
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from typing import Any

import pytest

from agentnet.console.server import ConsoleServer
from agentnet.console.state import (
    Approvals,
    Collector,
    ConsoleConfig,
    Incident,
    NodeTarget,
    connection_report,
    describe_error,
    parse_nodes,
    summarize_block,
    tx_id,
)
from agentnet.metrics import ChainMetrics
from agentnet.net import NodeClient, NodeInfo, block_hash

VALS = ("aa" * 32, "bb" * 32, "cc" * 32)
GENESIS = "11" * 32
NOW = 1_000_000


def _metrics(height: int = 10, tip_ms: int = NOW, tip: str = "77" * 32, **kw: Any) -> ChainMetrics:
    return ChainMetrics(
        height=height,
        tip_hash=tip,
        tip_slot=tip_ms // 1000,
        tip_timestamp_ms=tip_ms,
        slot_ms=1000,
        mempool_size=kw.get("mempool_size", 0),
        mempool_capacity=100,
        fee_floor=1,
        max_block_txs=10,
        validators=VALS,
        blocks_by_proposer={v: 3 for v in VALS},
        missed_in_a_row=kw.get("missed", {v: 0 for v in VALS}),
        total_supply=1000,
    )


def _block(height: int, proposer: str) -> dict[str, Any]:
    return {
        "header": {
            "height": height,
            "parent": "00" * 32,
            "slot": (NOW - (10 - height) * 1000) // 1000,
            "timestamp_ms": NOW - (10 - height) * 1000,
            "tx_root": "00" * 32,
            "gov_root": "00" * 32,
            "proposer": proposer,
        },
        "txs": [],
        "votes": [],
        "signature": "ab" * 64,
    }


@dataclass
class FakeNode:
    metrics: ChainMetrics
    validator: str | None
    up: bool = True
    genesis: str = GENESIS
    peers: tuple[str, ...] = ("10.0.0.2:7000",)
    calls: list[str] = field(default_factory=list)

    def _check(self, what: str) -> None:
        self.calls.append(what)
        if not self.up:
            raise ConnectionRefusedError("connection refused")

    def get_metrics(self) -> ChainMetrics:
        self._check("metrics")
        return self.metrics

    def node_info(self) -> NodeInfo:
        self._check("info")
        return NodeInfo(1, self.genesis, self.validator, self.peers, 0, 1000, NOW - 60_000)

    def blocks(self, start: int, limit: int) -> list[dict[str, Any]]:
        self._check("blocks")
        top = self.metrics.height
        return [_block(h, VALS[h % 3]) for h in range(start, min(top, start + limit - 1) + 1)]


class _Reader:
    """Adapts FakeNode to the reader interface (``metrics`` is a method)."""

    def __init__(self, node: FakeNode) -> None:
        self.node = node

    def metrics(self) -> ChainMetrics:
        return self.node.get_metrics()

    def node_info(self) -> NodeInfo:
        return self.node.node_info()

    def blocks(self, start: int, limit: int) -> list[dict[str, Any]]:
        return self.node.blocks(start, limit)


def _cluster() -> tuple[Collector, dict[str, FakeNode]]:
    nodes = {f"node-{i}": FakeNode(_metrics(), VALS[i]) for i in range(3)}
    targets = [NodeTarget(name, name, 7000) for name in nodes]
    c = Collector(targets, ConsoleConfig(), reader=lambda t: _Reader(nodes[t.name]))
    return c, nodes


def test_parse_node_and_approvals() -> None:
    assert NodeTarget.parse("node-0=node-0:7000") == NodeTarget("node-0", "node-0", 7000)
    assert NodeTarget.parse("127.0.0.1:7001").name == "127.0.0.1"
    with pytest.raises(ValueError):
        NodeTarget.parse("node-0")
    assert Approvals.parse("2-of-3") == Approvals(2, 3, False)
    with pytest.raises(ValueError):
        Approvals.parse("4-of-3")


def test_healthy_cluster_has_no_incidents_and_labels_validators() -> None:
    c, _ = _cluster()
    c.poll(NOW + 500)
    s = c.snapshot(NOW + 500)
    assert s["console"]["mode"] == "read-only"
    assert s["console"]["action_token"] == "not-implemented"
    assert s["network"]["height"] == 10 and s["network"]["nodes_reachable"] == 3
    assert [v["label"] for v in s["validators"]] == ["node-0", "node-1", "node-2"]
    assert all(v["status"] == "ok" for v in s["validators"])
    assert s["incidents"] == [] and s["proposals"] == []
    assert [b["height"] for b in s["recent_blocks"]][:3] == [10, 9, 8]
    json.dumps(s)  # the whole snapshot is JSON


def test_stopped_validator_opens_incidents_and_policy_blocks_removal() -> None:
    c, nodes = _cluster()
    c.poll(NOW)
    # node-2 stops; the others go on in their own slots, and the chain counts
    # the slots node-2 misses
    nodes["node-2"].up = False
    for k in range(1, 5):
        missing = _metrics(height=10 + k, tip_ms=NOW + k * 1000, missed={VALS[2]: k})
        for n in nodes.values():
            n.metrics = missing
        c.poll(NOW + k * 1000 + 100)
    s = c.snapshot(NOW + 4_100)
    detectors = {i["detector"]: i for i in s["incidents"] if i["status"] == "open"}
    assert set(detectors) == {"node-unreachable", "missed-slots"}
    assert detectors["node-unreachable"]["severity"] == 1  # it was a validator
    assert "node-2" in detectors["missed-slots"]["title"]
    (prop,) = s["proposals"]
    assert prop["kind"] == "remove_validator" and prop["target"] == VALS[2]
    # three validators is the policy minimum, so removal is refused
    assert prop["state"] == "blocked" and "below 3" in prop["policy_reason"]
    assert detectors["missed-slots"]["proposal"] == prop["id"]
    vals = {v["label"]: v for v in s["validators"]}
    assert vals["node-2"]["status"] == "offline" and vals["node-2"]["missed"] == 4

    # node-2 comes back and produces again: incidents close by themselves
    nodes["node-2"].up = True
    back = _metrics(height=16, tip_ms=NOW + 6_000)
    for n in nodes.values():
        n.metrics = back
    c.poll(NOW + 6_500)
    s = c.snapshot(NOW + 6_500)
    assert all(i["status"] == "resolved" for i in s["incidents"])
    assert any("đóng" in a["text"] for a in s["audit"])


def test_no_new_block_opens_a_chain_stall() -> None:
    c, nodes = _cluster()
    c.poll(NOW)
    c.poll(NOW + 12_000)
    stall = [i for i in c.snapshot(NOW + 12_000)["incidents"] if i["detector"] == "chain-stall"]
    assert len(stall) == 1 and "#10" in stall[0]["title"]
    for n in nodes.values():
        n.metrics = _metrics(height=11, tip_ms=NOW + 12_500)
    c.poll(NOW + 13_000)
    assert all(i["status"] == "resolved" for i in c.snapshot(NOW + 13_000)["incidents"])


def test_lag_divergence_and_mempool_detectors() -> None:
    c, nodes = _cluster()
    nodes["node-1"].metrics = _metrics(height=10, tip="99" * 32)
    nodes["node-2"].metrics = _metrics(height=3)
    nodes["node-0"].metrics = _metrics(mempool_size=95)
    c.poll(NOW + 500)
    open_ = {i["detector"] for i in c.snapshot(NOW + 500)["incidents"]}
    assert {"tip-divergence", "node-lag", "mempool-cap"} <= open_


def test_genesis_change_clears_block_cache() -> None:
    c, nodes = _cluster()
    c.poll(NOW)
    assert c.blocks
    for n in nodes.values():
        n.genesis = "22" * 32
        n.metrics = _metrics(height=2)
    c.poll(NOW + 2_000)
    assert max(c.blocks) == 2


def test_agents_never_apply_anything() -> None:
    c, nodes = _cluster()
    full = _metrics(mempool_size=90)
    for n in nodes.values():
        n.metrics = full
    c.poll(NOW)
    (prop,) = c.snapshot(NOW)["proposals"]
    assert prop["kind"] == "set_fee_floor" and prop["state"] == "awaiting-approval"
    # nothing but reads ever reached a node
    for n in nodes.values():
        assert set(n.calls) <= {"metrics", "info", "blocks"}


def test_block_hash_and_tx_id_match_the_rust_ledger() -> None:
    chain_mod = pytest.importorskip("agentnet._chain")
    vals = [chain_mod.Keypair.insecure_from_label(f"v{i}") for i in range(3)]
    alice = chain_mod.Keypair.insecure_from_label("alice")
    chain = chain_mod.Chain([v.address for v in vals], {alice.address: 1000})
    tid = chain.submit_transfer(alice, vals[0].address, 10, 1, 0)
    by = {v.address: v for v in vals}
    ts = 5_000
    block = json.loads(chain.produce_block(by[chain.slot_owner(ts // chain.slot_ms)], ts))
    assert block_hash(block["header"]) == ChainMetrics.from_json(chain.metrics_json()).tip_hash
    assert tx_id(block["txs"][0]) == tid
    assert summarize_block(block)["fees"] == 1


# ---------- HTTP ----------


@pytest.fixture
def server() -> Iterator[str]:
    c, _ = _cluster()
    c.poll()
    srv = ConsoleServer(("127.0.0.1", 0), c)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{srv.server_address[1]}"
    finally:
        srv.shutdown()
        srv.server_close()


def _get(url: str) -> tuple[int, dict[str, str], bytes]:
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def test_http_routes(server: str) -> None:
    status, headers, body = _get(server + "/")
    assert status == 200 and b"<title>" in body
    assert "default-src 'self'" in headers["Content-Security-Policy"]
    status, _, body = _get(server + "/api/v1/state")
    assert status == 200 and json.loads(body)["network"]["height"] == 10
    status, _, body = _get(server + "/api/v1/blocks?limit=3")
    page = json.loads(body)
    assert [b["height"] for b in page["blocks"]] == [10, 9, 8]
    status, _, body = _get(server + "/api/v1/blocks?before=3&limit=5")
    assert [b["height"] for b in json.loads(body)["blocks"]] == [2, 1, 0]
    status, _, body = _get(server + "/api/v1/blocks/4")
    assert status == 200 and json.loads(body)["transactions"] == []
    assert _get(server + "/api/v1/blocks/99")[0] == 404
    assert _get(server + "/nope")[0] == 404
    assert _get(server + "/api/v1/blocks?limit=x")[0] == 400


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
def test_http_refuses_every_write(server: str, method: str) -> None:
    req = urllib.request.Request(server + "/api/v1/state", data=b"{}", method=method)
    with pytest.raises(urllib.error.HTTPError) as e:
        urllib.request.urlopen(req, timeout=5)
    assert e.value.code == 405
    assert e.value.headers["Allow"] == "GET, HEAD"


# ---------- against a real node ----------

NODE_BIN = pathlib.Path(__file__).resolve().parents[2] / "target" / "debug" / "agentnet-node"


@pytest.mark.skipif(not NODE_BIN.exists(), reason="build with: cargo build -p chain-node")
def test_live_node_read_requests() -> None:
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
        m = None
        while time.monotonic() < deadline:
            try:
                m = client.metrics()
                if m.height >= 3:
                    break
            except OSError:
                pass
            time.sleep(0.1)
        assert m is not None and m.height >= 3
        info = client.node_info()
        assert info.validator == m.validators[0] and info.peers == () and info.slot_ms == 50
        blocks = client.blocks(1, 3)
        assert [b["header"]["height"] for b in blocks] == [1, 2, 3]
        assert block_hash(client.blocks(m.height, 1)[0]["header"]) == m.tip_hash

        c = Collector([NodeTarget("solo", "127.0.0.1", port)], replace(ConsoleConfig()))
        c.poll()
        s = c.snapshot()
        assert s["network"]["reference"] == "solo"
        assert s["validators"][0]["label"] == "solo"
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def test_unreadable_node_gets_a_docker_hint() -> None:
    c, nodes = _cluster()
    nodes["node-1"].up = False
    c.poll(NOW)
    (n1,) = [n for n in c.snapshot(NOW)["nodes"] if n["name"] == "node-1"]
    assert not n1["reachable"] and "127.0.0.1" in n1["error"]
    err = socket.gaierror(-2, "Name or service not known")
    assert "host.docker.internal" in describe_error(err)


def test_parse_nodes_lists_and_ranges() -> None:
    assert parse_nodes("node-0:7000, node-1:7000") == [
        NodeTarget("node-0", "node-0", 7000),
        NodeTarget("node-1", "node-1", 7000),
    ]
    assert [t.name for t in parse_nodes("127.0.0.1:7000-7002")] == [
        "127.0.0.1:7000",
        "127.0.0.1:7001",
        "127.0.0.1:7002",
    ]
    assert parse_nodes("a=h:1;b=h:2\nc=h:3")[2] == NodeTarget("c", "h", 3)
    for bad in ["", "node-0", "h:9-7", "x=h:1-3", "a=h:1,a=h:2", "h:1-100"]:
        with pytest.raises(ValueError):
            parse_nodes(bad)


def test_connection_report_and_check_exit_code() -> None:
    c, nodes = _cluster()
    nodes["node-2"].up = False
    c.poll(NOW)
    ok, text = connection_report(c)
    assert not ok
    lines = text.splitlines()
    assert lines[0].startswith("OK") and "#10" in lines[0]
    assert lines[2].startswith("LỖI") and "từ chối" in lines[2]
    assert lines[-1] == "Đọc được 2/3 node."


def test_check_command_against_a_closed_port(capsys: pytest.CaptureFixture[str]) -> None:
    from agentnet.console.__main__ import main

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    assert main(["--check", "--nodes", f"x=127.0.0.1:{port}"]) == 1
    out = capsys.readouterr().out
    assert "LỖI" in out and "Đọc được 0/1 node." in out


def test_a_slow_node_does_not_hold_up_the_others() -> None:
    """A stopped container's name takes seconds to look up. Meanwhile the
    other nodes stay current, and the real reason is shown once it is known."""
    c, nodes = _cluster()
    c.poll(NOW)
    release = threading.Event()
    slow_reads: list[str] = []

    class Slow(_Reader):
        def metrics(self) -> ChainMetrics:
            slow_reads.append("metrics")
            assert release.wait(10)
            raise socket.gaierror(-2, "Name or service not known")

    healthy = c._reader
    c._reader = lambda t: Slow(nodes[t.name]) if t.name == "node-2" else healthy(t)

    start = time.monotonic()
    for i in (1, 2, 3):
        for name in ("node-0", "node-1"):
            nodes[name].metrics = _metrics(10 + i, NOW + i * 1000)
        c.poll(NOW + i * 1000, wait_s=0.05)
        assert c.nodes["node-0"].metrics.height == c.nodes["node-1"].metrics.height == 10 + i
    assert time.monotonic() - start < 5
    assert slow_reads == ["metrics"]  # one read at a time, not one per poll
    assert c.nodes["node-2"].reachable and c.nodes["node-2"].last_seen_ms == NOW
    assert c.reference != "node-2"

    release.set()
    c.poll(NOW + 4000)
    assert not c.nodes["node-2"].reachable
    assert "không phân giải được" in (c.nodes["node-2"].error or "")
    assert any(i.key == "node-down:node-2" for i in c.incidents)


def test_a_read_that_never_ends_counts_as_unreachable() -> None:
    c, nodes = _cluster()
    c.config = replace(c.config, read_overdue_s=0.0)
    c.poll(NOW)
    release = threading.Event()

    class Hung(_Reader):
        def metrics(self) -> ChainMetrics:
            release.wait(10)
            return super().metrics()

    healthy = c._reader
    c._reader = lambda t: Hung(nodes[t.name]) if t.name == "node-2" else healthy(t)
    try:
        c.poll(NOW + 1000, wait_s=0.05)
        assert not c.nodes["node-2"].reachable
        assert "quá thời gian chờ" in (c.nodes["node-2"].error or "")
        assert c.nodes["node-0"].reachable
    finally:
        release.set()
    c.poll(NOW + 2000)  # the late answer arrives and the node is back
    assert c.nodes["node-2"].reachable


def test_check_command_reads_node_and_nodes_together(capsys: pytest.CaptureFixture[str]) -> None:
    from agentnet.console.__main__ import main

    ports = []
    for _ in range(2):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            ports.append(s.getsockname()[1])
    args = ["--check", "--node", f"a=127.0.0.1:{ports[0]}", "--nodes", f"b=127.0.0.1:{ports[1]}"]
    assert main(args) == 1
    assert "Đọc được 0/2 node." in capsys.readouterr().out


def test_a_tie_between_two_geneses_keeps_the_one_already_followed() -> None:
    c, nodes = _cluster()
    del nodes["node-2"]
    c.nodes.pop("node-2")
    c.poll(NOW)
    first = c.genesis
    # node-0 moves to another chain; one node on each side
    nodes["node-0"].genesis = "22" * 32
    kept = len(c.blocks)
    for k in range(1, 6):
        c.poll(NOW + k * 1000)
        assert c.genesis == first
    assert len(c.blocks) >= kept


def test_blocks_are_fetched_without_holding_the_lock() -> None:
    c, nodes = _cluster()
    seen: list[bool] = []

    class Watching(_Reader):
        def blocks(self, start: int, limit: int) -> list[dict[str, Any]]:
            # a web request on another thread can take the lock meanwhile
            got: list[bool] = []

            def try_lock() -> None:
                ok = c.lock.acquire(timeout=1)
                got.append(ok)
                if ok:
                    c.lock.release()

            t = threading.Thread(target=try_lock)
            t.start()
            t.join()
            seen.extend(got)
            return super().blocks(start, limit)

    c._reader = lambda t: Watching(nodes[t.name])
    c.poll(NOW)
    assert seen and all(seen)
    assert max(c.blocks) == 10


def test_trimming_incidents_never_drops_an_open_one() -> None:
    c, nodes = _cluster()
    c.poll(NOW)
    nodes["node-2"].up = False
    c.poll(NOW + 1000)
    (open_,) = [i for i in c.incidents if i.status != "resolved"]
    for k in range(250):
        c.incidents.append(Incident(f"OLD-{k}", f"old:{k}", "x", 3, "old", NOW))
        c.incidents[-1].status = "resolved"
    c.poll(NOW + 2000)
    assert len(c.incidents) <= 200
    assert open_ in c.incidents
    assert [i for i in c.incidents if i.status != "resolved"] == [open_]
