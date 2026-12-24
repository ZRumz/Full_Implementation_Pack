from __future__ import annotations

import pytest

from agentnet.metrics import ChainMetrics

VALS = tuple(f"{i:064x}" for i in range(1, 6))


@pytest.fixture
def metrics() -> ChainMetrics:
    return ChainMetrics(
        height=10,
        tip_hash="00" * 32,
        tip_slot=12,
        tip_timestamp_ms=12_000,
        slot_ms=1_000,
        mempool_size=10,
        mempool_capacity=100,
        fee_floor=4,
        max_block_txs=50,
        validators=VALS,
        missed_in_a_row={v: 0 for v in VALS},
    )
