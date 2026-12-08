"""Resolve the Mayhem Core fixtures for a recursive checkout or a standalone adapter."""

import os
from pathlib import Path


def core_fixtures() -> Path:
    configured = os.environ.get("MAYHEM_CORE_E2E")
    if configured:
        return Path(configured).resolve()
    adapter = Path(__file__).resolve().parents[2]
    return adapter.parent / "mayhem-server/app/tests/e2e"


def core_build_dir(fixtures: Path) -> Path:
    checkout = fixtures.parents[2] if fixtures.parents[1].name == "app" else fixtures.parents[3]
    return checkout / "target/debug"
