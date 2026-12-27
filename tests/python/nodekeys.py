"""Key files for live-node tests, made with ``agentnet-node keygen``."""

from __future__ import annotations

import pathlib
import subprocess

NODE_BIN = pathlib.Path(__file__).resolve().parents[2] / "target" / "debug" / "agentnet-node"


def make_keys(out: pathlib.Path, names: list[str]) -> dict[str, str]:
    """Write ``NAME.key`` files and ``validators.txt`` into ``out``; return
    each name's address. The secret keys stay in the files."""
    printed = subprocess.run(
        [str(NODE_BIN), "keygen", "--out", str(out), "--validators-file", "validators.txt", *names],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return dict(line.split() for line in printed.splitlines())
