from __future__ import annotations

from pathlib import Path

import pytest

SAMPLES = Path(__file__).resolve().parents[2] / "data" / "samples"


def _read(name: str) -> list[str]:
    path = SAMPLES / name
    if not path.exists():
        pytest.skip(f"sample {path} missing (run scripts/record_sample.py)")
    return [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


@pytest.fixture(scope="session")
def v2_lines() -> list[str]:
    return _read("posts.jsonl")


@pytest.fixture(scope="session")
def v1_lines() -> list[str]:
    return _read("posts_v1.jsonl")
