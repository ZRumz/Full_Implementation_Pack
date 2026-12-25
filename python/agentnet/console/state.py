"""What the operator console knows about the network, and how it learns it.

The console only reads. :class:`Collector` polls every node over the
read-only requests of the peer protocol (``get_metrics``, ``get_node_info``,
``get_blocks``), runs the agents against those readings in advisory mode, and
turns the readings into incidents. Nothing here can change a node: the
adapter handed to the coordinator refuses to apply anything, and the console
holds no keys.
"""

from __future__ import annotations

import hashlib
import re
import socket
import threading
import time
from collections import deque
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, wait
from dataclasses import asdict, dataclass, field, is_dataclass
from typing import Any, Protocol

from agentnet.actions import Action, AddValidator, RemoveValidator, SetFeeFloor
from agentnet.agents import FeeAgent, LivenessAgent
from agentnet.agents.base import Agent
from agentnet.coordinator import AuditEntry, Coordinator
from agentnet.metrics import ChainMetrics
from agentnet.net import NodeClient, NodeInfo, ProtocolError, block_hash
from agentnet.policy import Policy

#: Blocks kept for the overview, the validator view and the block timeline.
RECENT_BLOCKS = 256
HISTORY_POINTS = 180
AUDIT_ENTRIES = 500
#: A proposal no agent has repeated for this long is shown as inactive.
PROPOSAL_ACTIVE_MS = 60_000


def now_ms() -> int:
    return int(time.time() * 1000)


@dataclass(frozen=True)
class NodeTarget:
    """One node the console reads, such as a Docker service."""

    name: str
    host: str
    port: int

    @classmethod
    def parse(cls, spec: str) -> NodeTarget:
        """``name=host:port``, or ``host:port`` to use the host as the name."""
        name, _, addr = spec.rpartition("=")
        host, sep, port = addr.rpartition(":")
        if not sep or not host or not port.isdigit():
            raise ValueError(f"node must be NAME=HOST:PORT, got {spec!r}")
        return cls(name or host, host, int(port))

    @property
    def endpoint(self) -> str:
        return f"{self.host}:{self.port}"


def parse_nodes(text: str) -> list[NodeTarget]:
    """Parse the node list the console reads.

    Entries are separated by commas, semicolons, spaces or new lines. Each is
    ``NAME=HOST:PORT``, ``HOST:PORT``, or a port range ``HOST:FIRST-LAST``
    for nodes published side by side, such as ``127.0.0.1:7000-7003``. An
    entry without a name is named after its host, or after host and port
    when several entries share a host.
    """
    raw: list[tuple[str, str, int]] = []
    for entry in re.split(r"[,;\s]+", text.strip()):
        if not entry:
            continue
        name, _, addr = entry.rpartition("=")
        host, sep, ports = addr.rpartition(":")
        m = re.fullmatch(r"(\d+)(?:-(\d+))?", ports)
        if not sep or not host or m is None:
            raise ValueError(f"node must be NAME=HOST:PORT or HOST:PORT, got {entry!r}")
        first, last = int(m.group(1)), int(m.group(2) or m.group(1))
        if not 0 < first <= last < 65536 or last - first > 64:
            raise ValueError(f"bad port range in {entry!r}")
        if name and first != last:
            raise ValueError(f"a named node takes one port, got {entry!r}")
        raw.extend((name, host, port) for port in range(first, last + 1))
    if not raw:
        raise ValueError("no nodes given")
    hosts = [h for n, h, _ in raw if not n]
    out = [
        NodeTarget(n or (h if hosts.count(h) == 1 else f"{h}:{port}"), h, port)
        for n, h, port in raw
    ]
    names = [t.name for t in out]
    if len(set(names)) != len(names):
        raise ValueError("node names must be unique")
    return out


@dataclass(frozen=True)
class Approvals:
    """How many approver signatures an ActionToken would need. The number is
    an open decision (ARCH-BASELINE-002, 17.3), so it is shown, never used."""

    required: int = 2
    of: int = 3
    settled: bool = False

    @classmethod
    def parse(cls, spec: str, settled: bool = False) -> Approvals:
        m, sep, n = spec.partition("-of-")
        if not sep or not m.isdigit() or not n.isdigit() or not 1 <= int(m) <= int(n):
            raise ValueError(f"approvals must look like 2-of-3, got {spec!r}")
        return cls(int(m), int(n), settled)


class NodeReader(Protocol):
    def metrics(self) -> ChainMetrics: ...

    def node_info(self) -> NodeInfo: ...

    def blocks(self, start: int, limit: int) -> list[dict[str, Any]]: ...


@dataclass
class NodeStatus:
    target: NodeTarget
    reachable: bool = False
    error: str | None = None
    latency_ms: float | None = None
    metrics: ChainMetrics | None = None
    info: NodeInfo | None = None
    polled_ms: int = 0
    last_seen_ms: int | None = None


@dataclass
class Incident:
    id: str
    key: str
    detector: str
    severity: int
    title: str
    opened_ms: int
    status: str = "open"
    resolved_ms: int | None = None
    timeline: list[tuple[int, str]] = field(default_factory=list)
    proposal: str | None = None


@dataclass
class Proposal:
    id: str
    key: str
    agent: str
    kind: str
    target: str
    reason: str
    policy_approved: bool
    policy_reason: str
    first_ms: int
    last_ms: int
    height: int
    count: int = 1


class _SnapshotAdapter:
    """Chain adapter over the latest reading. ``apply`` always refuses: the
    console is read-only, and a change reaches the chain only as a
    transaction carrying an ActionToken, which this code base does not have
    yet."""

    def __init__(self) -> None:
        self.current: ChainMetrics | None = None

    def metrics(self) -> ChainMetrics:
        if self.current is None:
            raise RuntimeError("no reading yet")
        return self.current

    def apply(self, action: Action) -> None:
        raise NotImplementedError(
            "read-only console: an approved change needs an ActionToken, which is not built yet"
        )


def connection_report(collector: Collector) -> tuple[bool, str]:
    """One line per node after a poll: whether it could be read, and why not.
    Returns whether every node could be read."""
    lines = []
    with collector.lock:
        nodes = list(collector.nodes.values())
    width = max(len(n.target.name) for n in nodes)
    for n in nodes:
        head = f"{n.target.name:<{width}}  {n.target.endpoint:<24}"
        if n.reachable and n.metrics is not None:
            role = "validator" if n.info and n.info.validator else "theo dõi"
            peers = len(n.info.peers) if n.info else 0
            lines.append(
                f"OK    {head} #{n.metrics.height}, {role}, {peers} peer, {n.latency_ms} ms"
            )
        else:
            lines.append(f"LỖI   {head} {n.error}")
    ok = all(n.reachable for n in nodes)
    total = len(nodes)
    good = sum(1 for n in nodes if n.reachable)
    lines.append(f"Đọc được {good}/{total} node.")
    return ok, "\n".join(lines)


def describe_error(e: BaseException) -> str:
    """A short reason a node could not be read, with a hint for the usual
    Docker mistakes (wrong host name, port not published, node bound to
    127.0.0.1 inside its container)."""
    if isinstance(e, socket.gaierror):
        return (
            "không phân giải được tên máy: container đã dừng, sai tên service, "
            "hoặc cần dùng host.docker.internal"
        )
    if isinstance(e, ConnectionRefusedError):
        return "bị từ chối kết nối: node chưa chạy, sai cổng, hoặc node chỉ nghe trên 127.0.0.1"
    if isinstance(e, TimeoutError | socket.timeout):
        return "quá thời gian chờ: không có đường mạng tới node"
    if isinstance(e, ProtocolError):
        return f"node trả lời không đúng giao thức: {e}"
    return f"{type(e).__name__}: {e}" if str(e) else type(e).__name__


def _action_fields(action: Action) -> tuple[str, str]:
    if isinstance(action, SetFeeFloor):
        return "set_fee_floor", str(action.floor)
    if isinstance(action, RemoveValidator):
        return "remove_validator", action.address
    if isinstance(action, AddValidator):
        return "add_validator", action.address
    return type(action).__name__, ""  # pragma: no cover - Action is closed


def policy_version(policy: Policy) -> str:
    """Short digest of the policy limits, recorded with each decision."""
    return hashlib.sha256(repr(policy.limits).encode()).hexdigest()[:12]


@dataclass
class ConsoleConfig:
    poll_ms: int = 2_000
    #: Tip older than this many slots counts as a stall (at least 10 s).
    stall_slots: int = 5
    lag_blocks: int = 5
    approvals: Approvals = field(default_factory=Approvals)
    rpc_timeout_s: float = 1.5
    #: How long one round of the poll loop waits for the nodes. A node that
    #: needs longer is picked up by a later round, so it never holds up the
    #: others. Looking up the name of a stopped container takes seconds, and
    #: ``getaddrinfo`` has no timeout of its own.
    read_wait_s: float = 0.5
    #: A node whose read is still running after this long counts as unreachable.
    read_overdue_s: float = 5.0


class Collector:
    """Polls the nodes and keeps everything the console shows."""

    def __init__(
        self,
        targets: Sequence[NodeTarget],
        config: ConsoleConfig | None = None,
        reader: Callable[[NodeTarget], NodeReader] | None = None,
        agents: Sequence[Agent] | None = None,
        policy: Policy | None = None,
    ) -> None:
        if not targets:
            raise ValueError("at least one node is needed")
        names = [t.name for t in targets]
        if len(set(names)) != len(names):
            raise ValueError("node names must be unique")
        self.config = config or ConsoleConfig()
        timeout = self.config.rpc_timeout_s
        self._reader = reader or (lambda t: NodeClient(t.host, t.port, timeout=timeout))
        self.nodes = {t.name: NodeStatus(t) for t in targets}
        self.policy = policy or Policy()
        self.policy_version = policy_version(self.policy)
        self._adapter = _SnapshotAdapter()
        self.coordinator = Coordinator(
            self._adapter,
            list(agents) if agents is not None else [LivenessAgent(), FeeAgent()],
            self.policy,
        )
        self.lock = threading.RLock()
        # One read per node at a time, each in its own thread.
        self._pool = ThreadPoolExecutor(len(self.nodes), thread_name_prefix="read-node")
        self._reads: dict[str, tuple[float, Future[NodeStatus]]] = {}
        self.reference: str | None = None
        self.genesis: str | None = None
        self.blocks: dict[int, dict[str, Any]] = {}
        self.history: deque[tuple[int, int]] = deque(maxlen=HISTORY_POINTS)
        self.incidents: list[Incident] = []
        self.proposals: dict[str, Proposal] = {}
        self.audit: deque[dict[str, Any]] = deque(maxlen=AUDIT_ENTRIES)
        self._inc_seq = 0
        self._prop_seq = 0
        self.started_ms = now_ms()
        self._log(self.started_ms, "console", "Bảng vận hành khởi động, chế độ chỉ đọc")

    # ---------- polling ----------

    def poll(self, at_ms: int | None = None, wait_s: float | None = None) -> None:
        """Read the nodes in parallel, then update blocks, agents and incidents.

        Waits for every node by default. With ``wait_s``, a node that has not
        answered by then keeps its last status, and its answer is used by the
        first poll after it arrives."""
        readings = self._read_all(wait_s)
        t = now_ms() if at_ms is None else at_ms
        with self.lock:
            for r in readings:
                prev = self.nodes[r.target.name]
                r.polled_ms = t
                if r.reachable:
                    r.last_seen_ms = t
                else:
                    r.last_seen_ms = prev.last_seen_ms
                    r.info = prev.info  # keep the last known role of a node that went away
                self.nodes[r.target.name] = r
            self._choose_reference(t)
            ref = self._ref_status()
            if ref is not None and ref.metrics is not None:
                self.history.append((t, ref.metrics.height))
                self._refresh_blocks(ref)
                self._run_agents(ref.metrics, t)
            self._detect(t)

    def _read_all(self, wait_s: float | None) -> list[NodeStatus]:
        """The readings that are ready within ``wait_s``, one per node at most."""
        for name, n in self.nodes.items():
            if name not in self._reads:
                read = self._pool.submit(self._read, n.target)
                self._reads[name] = (time.monotonic(), read)
        wait([read for _, read in self._reads.values()], timeout=wait_s)
        readings = []
        for name, (started, read) in list(self._reads.items()):
            if read.done():
                del self._reads[name]
                readings.append(read.result())
            elif (
                self.nodes[name].reachable
                and time.monotonic() - started > self.config.read_overdue_s
            ):
                late = NodeStatus(self.nodes[name].target)
                late.error = describe_error(TimeoutError())
                readings.append(late)
        return readings

    def _read(self, target: NodeTarget) -> NodeStatus:
        status = NodeStatus(target)
        client = self._reader(target)
        start = time.perf_counter()
        try:
            status.metrics = client.metrics()
            status.latency_ms = round((time.perf_counter() - start) * 1000, 1)
            status.info = client.node_info()
            status.reachable = True
        except Exception as e:  # any failure means the node cannot be read now
            status.error = describe_error(e)
        return status

    def _choose_reference(self, t: int) -> None:
        live = [n for n in self.nodes.values() if n.reachable and n.metrics and n.info]
        # Prefer nodes that answered in this poll: blocks are fetched from the
        # reference, and one that has just stopped would hold up the poll.
        live = [n for n in live if n.polled_ms == t] or live
        if not live:
            self.reference = None
            return
        genesis_votes: dict[str, int] = {}
        for n in live:
            assert n.info is not None
            genesis_votes[n.info.genesis] = genesis_votes.get(n.info.genesis, 0) + 1
        genesis = max(genesis_votes, key=lambda g: genesis_votes[g])
        if self.genesis is not None and genesis != self.genesis:
            # The network was started again from a new genesis: start over.
            self.blocks.clear()
            self.history.clear()
            self._log(now_ms(), "console", "Genesis đổi; xoá dữ liệu block đã lưu")
        self.genesis = genesis
        same = [n for n in live if n.info is not None and n.info.genesis == genesis]
        best = max(same, key=lambda n: n.metrics.height if n.metrics else -1)
        self.reference = best.target.name

    def _ref_status(self) -> NodeStatus | None:
        return self.nodes.get(self.reference) if self.reference else None

    def reference_reader(self) -> NodeReader | None:
        with self.lock:
            ref = self._ref_status()
            return self._reader(ref.target) if ref else None

    def _refresh_blocks(self, ref: NodeStatus) -> None:
        assert ref.metrics is not None
        top = ref.metrics.height
        if self.blocks and max(self.blocks) > top:
            self.blocks.clear()
        have = max(self.blocks) if self.blocks else 0
        start = max(have + 1, top - RECENT_BLOCKS + 1, 1)
        if start > top:
            return
        try:
            raw = self._reader(ref.target).blocks(start, min(128, top - start + 1))
        except Exception:
            return
        for b in raw:
            s = summarize_block(b)
            self.blocks[s["height"]] = s
        for h in sorted(self.blocks)[:-RECENT_BLOCKS]:
            del self.blocks[h]

    def _run_agents(self, metrics: ChainMetrics, t: int) -> None:
        self._adapter.current = metrics
        for entry in self.coordinator.step(t):
            self._record_proposal(entry)
        # The coordinator's own log is not needed: the console keeps its own.
        self.coordinator.audit.clear()

    def _record_proposal(self, e: AuditEntry) -> None:
        kind, target = _action_fields(e.action)
        key = f"{e.agent}:{kind}:{target}"
        p = self.proposals.get(key)
        if p is not None and e.now_ms - p.last_ms <= PROPOSAL_ACTIVE_MS:
            p.last_ms, p.count, p.height = e.now_ms, p.count + 1, e.height
            p.reason = getattr(e.action, "reason", "") or p.reason
            p.policy_approved, p.policy_reason = e.decision.approved, e.decision.reason
            return
        self._prop_seq += 1
        p = Proposal(
            id=f"P-{self._prop_seq}",
            key=key,
            agent=e.agent,
            kind=kind,
            target=target,
            reason=getattr(e.action, "reason", ""),
            policy_approved=e.decision.approved,
            policy_reason=e.decision.reason,
            first_ms=e.now_ms,
            last_ms=e.now_ms,
            height=e.height,
        )
        self.proposals[key] = p
        verdict = "qua chính sách, chờ người duyệt" if p.policy_approved else "bị chính sách chặn"
        self._log(
            e.now_ms,
            "policy",
            f"{p.id} từ agent {p.agent} ({kind} {target[:12]}): {verdict}: {p.policy_reason}",
        )

    # ---------- detectors ----------

    def _detect(self, t: int) -> None:
        active: dict[str, tuple[str, int, str]] = {}  # key -> (detector, severity, title)
        live = [n for n in self.nodes.values() if n.reachable and n.metrics]
        ref = self._ref_status()
        labels = self.labels()

        for n in self.nodes.values():
            if not n.reachable:
                role = "validator" if n.info and n.info.validator else "node"
                active[f"node-down:{n.target.name}"] = (
                    "node-unreachable",
                    1 if role == "validator" else 2,
                    f"Không đọc được {role} {n.target.name} ({n.target.endpoint})",
                )
        if ref is not None and ref.metrics is not None and ref.info is not None:
            m = ref.metrics
            slot = max(ref.info.slot_ms, 1)
            stall_ms = max(self.config.stall_slots * slot, 10_000)
            age = t - m.tip_timestamp_ms
            if age > stall_ms:
                who = labels.get(m.next_proposer, m.next_proposer[:12])
                active["chain-stall"] = (
                    "chain-stall",
                    1,
                    f"Chuỗi dừng ở #{m.height}: tới lượt {who} nhưng không có block mới",
                )
            u = m.mempool_utilization
            if u >= 0.9:
                active["mempool"] = ("mempool-cap", 2, f"Mempool đầy {u:.0%}, vượt mức 90%")
            elif u >= 0.7:
                active["mempool"] = ("mempool-cap", 3, f"Mempool đầy {u:.0%}, vượt mức 70%")
            for n in live:
                assert n.metrics is not None
                if n.info is not None and n.info.genesis != self.genesis:
                    active[f"genesis:{n.target.name}"] = (
                        "genesis-mismatch",
                        1,
                        f"{n.target.name} chạy trên genesis khác với phần còn lại",
                    )
                    continue
                if m.height - n.metrics.height > self.config.lag_blocks:
                    active[f"lag:{n.target.name}"] = (
                        "node-lag",
                        2,
                        f"{n.target.name} chậm {m.height - n.metrics.height} block so với "
                        f"{ref.target.name}",
                    )
                if n.metrics.height == m.height and n.metrics.tip_hash != m.tip_hash:
                    active[f"fork:{m.height}"] = (
                        "tip-divergence",
                        1,
                        f"Hai node có block khác nhau ở cùng chiều cao #{m.height}",
                    )
            window = 2 * len(m.validators)
            for addr, count in self.skipped_turns(m, window).items():
                if count:
                    who = labels.get(addr, addr[:12])
                    active[f"skipped:{addr}"] = (
                        "skipped-turn",
                        2,
                        f"{who} bỏ lượt {count} lần trong {window} block gần nhất; "
                        "validator kế tiếp đã tạo block thay",
                    )
            if len(self.nodes) > 1:
                for n in live:
                    if n.info is not None and not n.info.peers:
                        active[f"isolated:{n.target.name}"] = (
                            "no-peers",
                            2,
                            f"{n.target.name} không có peer nào",
                        )

        open_by_key = {i.key: i for i in self.incidents if i.status != "resolved"}
        for key, (detector, sev, title) in active.items():
            inc = open_by_key.get(key)
            if inc is None:
                self._inc_seq += 1
                inc = Incident(f"INC-{self._inc_seq}", key, detector, sev, title, t)
                inc.timeline.append((t, f"Bộ phát hiện {detector} kích hoạt: {title}"))
                self.incidents.append(inc)
                self._log(t, "incident", f"{inc.id} mở: {title}")
            elif inc.title != title:
                inc.title = title
                inc.timeline.append((t, title))
            inc.proposal = self._related_proposal(inc)
        for key, inc in open_by_key.items():
            if key not in active:
                inc.status, inc.resolved_ms = "resolved", t
                inc.timeline.append((t, "Điều kiện không còn, tự đóng"))
                self._log(t, "incident", f"{inc.id} đóng: {inc.title}")
        del self.incidents[:-200]

    def _related_proposal(self, inc: Incident) -> str | None:
        if inc.detector != "chain-stall":
            return inc.proposal
        live = [
            p
            for p in self.proposals.values()
            if p.kind == "remove_validator" and p.last_ms >= inc.opened_ms
        ]
        return live[-1].id if live else inc.proposal

    def _log(self, t: int, kind: str, text: str) -> None:
        self.audit.appendleft(
            {"t": t, "kind": kind, "text": text, "policy_version": self.policy_version}
        )

    # ---------- views ----------

    def labels(self) -> dict[str, str]:
        """Validator address -> the name of the node that holds its key."""
        out: dict[str, str] = {}
        for n in self.nodes.values():
            if n.info is not None and n.info.validator:
                out[n.info.validator] = n.target.name
        return out

    def snapshot(self, at_ms: int | None = None) -> dict[str, Any]:
        t = now_ms() if at_ms is None else at_ms
        with self.lock:
            labels = self.labels()
            ref = self._ref_status()
            m = ref.metrics if ref else None
            info = ref.info if ref else None
            return {
                "now_ms": t,
                "console": {
                    "mode": "read-only",
                    "started_ms": self.started_ms,
                    "poll_ms": self.config.poll_ms,
                    "policy_version": self.policy_version,
                    "policy_limits": _limits_dict(self.policy),
                    "approvals": asdict(self.config.approvals),
                    "agent_autonomy": False,
                    "action_token": "not-implemented",
                    "slashing": "not-available",
                },
                "network": self._network(t, ref, m, info, labels),
                "nodes": [self._node(n, m, labels) for n in self.nodes.values()],
                "validators": self._validators(t, m, labels),
                "agents": self._agents(),
                "history": list(self.history),
                "recent_blocks": self._recent(
                    labels,
                    60,
                    list(m.validators) if m else None,
                    info.slot_ms if info else None,
                ),
                "proposals": [self._proposal(p, t, labels) for p in self._sorted_proposals()],
                "incidents": [self._incident(i) for i in reversed(self.incidents)],
                "audit": list(self.audit)[:100],
            }

    def _network(
        self,
        t: int,
        ref: NodeStatus | None,
        m: ChainMetrics | None,
        info: NodeInfo | None,
        labels: dict[str, str],
    ) -> dict[str, Any]:
        reachable = sum(1 for n in self.nodes.values() if n.reachable)
        base: dict[str, Any] = {
            "consensus": "round-robin-poa",
            "reference": ref.target.name if ref and ref.reachable else None,
            "nodes_total": len(self.nodes),
            "nodes_reachable": reachable,
            "genesis": self.genesis,
        }
        if m is None or info is None:
            return base
        return base | {
            "height": m.height,
            "tip_hash": m.tip_hash,
            "tip_timestamp_ms": m.tip_timestamp_ms,
            "tip_age_ms": t - m.tip_timestamp_ms,
            "next_proposer": m.next_proposer,
            "next_proposer_label": labels.get(m.next_proposer),
            "validators": list(m.validators),
            "fee_floor": m.fee_floor,
            "mempool_size": m.mempool_size,
            "mempool_capacity": m.mempool_capacity,
            "max_block_txs": m.max_block_txs,
            "total_supply": str(m.total_supply),
            "slot_ms": info.slot_ms,
            "blocks_per_min": self._rate(),
        }

    def _rate(self) -> float | None:
        if len(self.history) < 2:
            return None
        (t0, h0), (t1, h1) = self.history[0], self.history[-1]
        return round((h1 - h0) * 60_000 / (t1 - t0), 1) if t1 > t0 else None

    def _node(
        self, n: NodeStatus, ref: ChainMetrics | None, labels: dict[str, str]
    ) -> dict[str, Any]:
        m, info = n.metrics, n.info
        return {
            "name": n.target.name,
            "endpoint": n.target.endpoint,
            "reachable": n.reachable,
            "error": n.error,
            "latency_ms": n.latency_ms,
            "last_seen_ms": n.last_seen_ms,
            "height": m.height if m and n.reachable else None,
            "tip_hash": m.tip_hash if m and n.reachable else None,
            "lag": ref.height - m.height if ref and m and n.reachable else None,
            "mempool_size": m.mempool_size if m and n.reachable else None,
            "mempool_capacity": m.mempool_capacity if m else None,
            "fee_floor": m.fee_floor if m and n.reachable else None,
            "validator": info.validator if info else None,
            "peers": list(info.peers) if info and n.reachable else [],
            "best_peer_height": info.best_peer_height if info and n.reachable else None,
            "started_ms": info.started_ms if info else None,
            "genesis_ok": info.genesis == self.genesis if info else None,
            "is_reference": n.target.name == self.reference,
        }

    def skipped_turns(self, m: ChainMetrics, window: int) -> dict[str, int]:
        """How often each validator's scheduled turn went to the next
        validator, over the last ``window`` blocks. The scheduled proposer
        of height ``h`` is ``validators[h % len]``; a block from anyone else
        means the turn moved on because that validator was silent."""
        vals = m.validators
        out = dict.fromkeys(vals, 0)
        if not vals:
            return out
        for h in sorted(self.blocks)[-window:]:
            scheduled = vals[h % len(vals)]
            if h > 0 and self.blocks[h]["proposer"] != scheduled:
                out[scheduled] += 1
        return out

    def _validators(
        self, t: int, m: ChainMetrics | None, labels: dict[str, str]
    ) -> list[dict[str, Any]]:
        if m is None:
            return []
        last: dict[str, dict[str, Any]] = {}
        for h in sorted(self.blocks):
            b = self.blocks[h]
            last[b["proposer"]] = b
        holder = {n.info.validator: n for n in self.nodes.values() if n.info and n.info.validator}
        total = sum(m.blocks_by_proposer.values()) or 1
        stalled = self.nodes[self.reference].info if self.reference else None
        stall_ms = max(self.config.stall_slots * (stalled.slot_ms if stalled else 1000), 10_000)
        skipped = self.skipped_turns(m, 2 * len(m.validators))
        out = []
        for i, addr in enumerate(m.validators):
            node = holder.get(addr)
            if node is None:
                status = "no-node"
            elif not node.reachable:
                status = "offline"
            elif addr == m.next_proposer and t - m.tip_timestamp_ms > stall_ms:
                status = "missing-slot"
            elif skipped.get(addr):
                status = "skipping"
            else:
                status = "ok"
            lb = last.get(addr)
            out.append(
                {
                    "address": addr,
                    "label": labels.get(addr),
                    "slot": i,
                    "node": node.target.name if node else None,
                    "endpoint": node.target.endpoint if node else None,
                    "node_reachable": bool(node and node.reachable),
                    "blocks": m.blocks_by_proposer.get(addr, 0),
                    "share": round(m.blocks_by_proposer.get(addr, 0) / total, 4),
                    "is_next": addr == m.next_proposer,
                    "last_height": lb["height"] if lb else None,
                    "last_ms": lb["timestamp_ms"] if lb else None,
                    "status": status,
                    "skipped": skipped.get(addr, 0),
                }
            )
        return out

    def _recent(
        self,
        labels: dict[str, str],
        n: int,
        validators: list[str] | None = None,
        slot_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Recent blocks with their place in the schedule.

        The round-0 proposer of height ``h`` is ``validators[h % len]``
        (chain-core/src/consensus.rs). A block by anyone else was produced
        after a timeout, so ``on_schedule`` is False for it.
        """
        hs = sorted(self.blocks)[-n:]
        out = []
        for h in reversed(hs):
            b = dict(self.blocks[h])
            prev = self.blocks.get(h - 1)
            b["gap_ms"] = b["timestamp_ms"] - prev["timestamp_ms"] if prev else None
            b["gap_slots"] = (
                round(b["gap_ms"] / slot_ms, 2) if b["gap_ms"] is not None and slot_ms else None
            )
            b["label"] = labels.get(b["proposer"])
            expected = validators[h % len(validators)] if validators else None
            b["slot"] = h % len(validators) if validators else None
            b["expected"] = expected
            b["expected_label"] = labels.get(expected) if expected else None
            b["on_schedule"] = expected is None or b["proposer"] == expected
            out.append(b)
        return out

    def _agents(self) -> list[dict[str, Any]]:
        out = []
        for a in self.coordinator.agents:
            params: dict[str, Any] = {}
            if is_dataclass(a) and not isinstance(a, type):
                params = {
                    k: v
                    for k, v in asdict(a).items()
                    if not k.startswith("_") and k != "name" and not callable(v)
                }
            mine = [p for p in self.proposals.values() if p.agent == a.name]
            out.append(
                {
                    "name": a.name,
                    "type": type(a).__name__,
                    "params": params,
                    "proposals": len(mine),
                    "blocked": sum(1 for p in mine if not p.policy_approved),
                }
            )
        return out

    def _sorted_proposals(self) -> list[Proposal]:
        return sorted(self.proposals.values(), key=lambda p: p.last_ms, reverse=True)

    def _proposal(self, p: Proposal, t: int, labels: dict[str, str]) -> dict[str, Any]:
        active = t - p.last_ms <= PROPOSAL_ACTIVE_MS
        if not p.policy_approved:
            state = "blocked"
        elif active:
            state = "awaiting-approval"
        else:
            state = "inactive"
        return asdict(p) | {
            "active": active,
            "state": state,
            "target_label": labels.get(p.target),
        }

    @staticmethod
    def _incident(i: Incident) -> dict[str, Any]:
        d = asdict(i)
        d["timeline"] = [{"t": t, "text": x} for t, x in i.timeline]
        return d


def _limits_dict(policy: Policy) -> dict[str, Any]:
    d = asdict(policy.limits)
    d["validator_allowlist"] = sorted(d["validator_allowlist"])
    return d


def summarize_block(b: dict[str, Any]) -> dict[str, Any]:
    h = b["header"]
    return {
        "height": int(h["height"]),
        "hash": block_hash(h),
        "parent": h["parent"],
        "timestamp_ms": int(h["timestamp_ms"]),
        "proposer": h["proposer"],
        "tx_root": h["tx_root"],
        "txs": len(b.get("txs", [])),
        "fees": sum(int(tx["fee"]) for tx in b.get("txs", [])),
    }


def block_detail(b: dict[str, Any]) -> dict[str, Any]:
    s = summarize_block(b)
    s["signature"] = b.get("signature")
    s["transactions"] = [
        {
            "id": tx_id(tx),
            "from": tx["from"],
            "to": tx["to"],
            "amount": int(tx["amount"]),
            "fee": int(tx["fee"]),
            "nonce": int(tx["nonce"]),
        }
        for tx in b.get("txs", [])
    ]
    return s


def tx_id(tx: dict[str, Any]) -> str:
    """Transaction id, as ``chain_core::Transaction::id`` computes it."""
    data = b"".join(
        [
            b"agentnet/tx/v1",
            bytes.fromhex(tx["from"]),
            bytes.fromhex(tx["to"]),
            int(tx["amount"]).to_bytes(8, "big"),
            int(tx["fee"]).to_bytes(8, "big"),
            int(tx["nonce"]).to_bytes(8, "big"),
            bytes.fromhex(tx["signature"]),
        ]
    )
    return hashlib.sha256(data).hexdigest()
