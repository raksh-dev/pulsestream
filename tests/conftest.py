"""
Shared pytest fixtures.

config.py reads every setting at import time, so tests that need different
config must set the environment *before* importing it and reload afterwards
(GAPS.md A5). `reload_config` does that safely and restores the original
module state on teardown.
"""
from __future__ import annotations

import importlib
import sys
from pathlib import Path

import pytest

# Make the project root importable (tests/ lives one level below it).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


@pytest.fixture
def reload_config(monkeypatch):
    """Return a callable that sets env vars and reloads config with them."""
    import config

    def _reload(**env):
        for key, value in env.items():
            if value is None:
                monkeypatch.delenv(key, raising=False)
            else:
                monkeypatch.setenv(key, str(value))
        return importlib.reload(config)

    yield _reload
    # Restore the pristine module for anything importing it later.
    importlib.reload(config)
