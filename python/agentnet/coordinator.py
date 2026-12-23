from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass

from agentnet.actions import Action
from agentnet.adapter import ChainAdapter
from agentnet.agents.base import Agent
from agentnet.policy import Decision, Policy

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class AuditEntry:
    now_ms: int
    height: int
    agent: str
    action: Action
    decision: Decision
    applied: bool
    error: str | None = None


class Coordinator:
    """Runs agents, routes every proposal through the policy, hands the
    approved ones to the adapter, and keeps an audit log of all of it.

    With a voting adapter, ``applied`` in the audit log means this
    validator's vote was cast; the chain enacts the change once a majority
    has voted.
    """

    def __init__(self, chain: ChainAdapter, agents: Sequence[Agent], policy: Policy) -> None:
        self.chain = chain
        self.agents = list(agents)
        self.policy = policy
        self.audit: list[AuditEntry] = []

    def step(self, now_ms: int) -> list[AuditEntry]:
        entries: list[AuditEntry] = []
        for agent in self.agents:
            # Re-read metrics per agent so each sees the effect of earlier
            # approvals in this step and the policy checks current state.
            metrics = self.chain.metrics()
            try:
                proposals = agent.observe(metrics, now_ms)
            except Exception:
                log.exception("agent %s failed; skipping this step", agent.name)
                continue
            for action in proposals:
                metrics = self.chain.metrics()
                decision = self.policy.review(action, metrics, now_ms)
                applied, error = False, None
                if decision.approved:
                    try:
                        self.chain.apply(action)
                        self.policy.record_applied(action, now_ms)
                        applied = True
                    except Exception as e:  # chain-level rejection
                        error = str(e)
                entry = AuditEntry(
                    now_ms, metrics.height, agent.name, action, decision, applied, error
                )
                log.info("%s", entry)
                entries.append(entry)
        self.audit.extend(entries)
        return entries
