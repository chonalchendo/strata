"""Global test configuration and fixtures.

Applies workarounds that must be in place before any test module imports.
"""

from __future__ import annotations

import decimal
import io

import pytest
from rich.console import Console

# ---------------------------------------------------------------------------
# Python 3.14 workaround for sqlglot / ibis
# ---------------------------------------------------------------------------
# sqlglot's Oracle compiler triggers decimal.InvalidOperation when parsing
# the literal "binary_double_nan" during ibis backend initialization. On
# Python 3.14+ this crashes the import of ibis.backends.sql.compilers,
# leaving the module in a permanently broken state for the rest of the
# test session.
#
# Disabling the trap early (before any ibis import touches compilers)
# allows the import to succeed harmlessly.
# ---------------------------------------------------------------------------
decimal.getcontext().traps[decimal.InvalidOperation] = False


# ---------------------------------------------------------------------------
# Shared CLI test fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def project_dir(tmp_path):
    """Create a minimal project directory with strata.yaml."""
    config = tmp_path / "strata.yaml"
    config.write_text(
        """
name: test-project
default_env: dev
environments:
  dev:
    registry:
      kind: sqlite
      path: .strata/registry.db
    backend:
      kind: duckdb
      path: .strata/data
      catalog: features
"""
    )
    return tmp_path


@pytest.fixture
def capture_console(monkeypatch):
    """Replace cli_mod.console with a StringIO-backed Console for capture."""
    import strata.cli as cli_mod

    buf = io.StringIO()
    test_console = Console(file=buf, force_terminal=False, width=200)
    monkeypatch.setattr(cli_mod, "console", test_console)
    return buf
