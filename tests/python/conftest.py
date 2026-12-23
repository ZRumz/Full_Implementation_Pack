from __future__ import annotations

import pytest

from agentnet.metrics import ChainMetrics

VALS = tuple(f"{i:064x}" for i in range(1, 6))


@pytest.fixture
def metrics() -> ChainMetrics:
    return ChainMetrics(
        height=10,
        tip_hash="00" * 32,
        tip_timestamp_ms=10_000,
        mempool_size=10,
        mempool_capacity=100,
        fee_floor=4,
        max_block_txs=50,
        validators=VALS,
        next_proposer=VALS[1],
    )
