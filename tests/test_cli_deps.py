"""Tests for strata deps command."""

from __future__ import annotations

import io
import json
from unittest.mock import MagicMock, patch

import pytest
from rich.console import Console

import strata.cli as cli_mod
import strata.core as core
import strata.sources as sources
from strata.cli import app
from strata.infra.backends.local.storage import LocalSourceConfig


def run_cli(args: list[str]) -> None:
    """Run CLI command, catching successful exit."""
    try:
        app(args)
    except SystemExit as e:
        if e.code != 0:
            raise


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
    buf = io.StringIO()
    test_console = Console(file=buf, force_terminal=False, width=200)
    monkeypatch.setattr(cli_mod, "console", test_console)
    return buf


# ---------------------------------------------------------------------------
# Fixtures: real SDK objects for a 3-table DAG
# ---------------------------------------------------------------------------

_user_entity = core.Entity(name="user", join_keys=["user_id"])

_tx_source = sources.BatchSource(
    name="raw_transactions",
    config=LocalSourceConfig(path="./data/transactions.parquet"),
)

_source_transactions = core.FeatureTable(
    name="source_transactions",
    source=_tx_source,
    entity=_user_entity,
)

_user_features = core.FeatureTable(
    name="user_features",
    source=_source_transactions,  # depends on source_transactions
    entity=_user_entity,
)

_user_risk = core.FeatureTable(
    name="user_risk",
    source=_user_features,  # depends on user_features
    entity=_user_entity,
)


def _mock_discovered():
    """Return mock DiscoveredObject list wrapping the real FeatureTables."""
    tables = [_source_transactions, _user_features, _user_risk]
    discovered = []
    for ft in tables:
        d = MagicMock()
        d.kind = "feature_table"
        d.name = ft.name
        d.obj = ft
        discovered.append(d)
    return discovered


# ---------------------------------------------------------------------------
# Help output
# ---------------------------------------------------------------------------


class TestDepsHelp:
    def test_deps_help_shows_all_options(self, capsys):
        """deps --help should show table, --all, --reverse, --json."""
        with pytest.raises(SystemExit) as exc_info:
            app(["deps", "--help"])

        assert exc_info.value.code == 0
        captured = capsys.readouterr()
        assert "--all" in captured.out
        assert "--reverse" in captured.out
        assert "--json" in captured.out
        assert "--env" in captured.out


# ---------------------------------------------------------------------------
# Single table upstream
# ---------------------------------------------------------------------------


class TestDepsSingleUpstream:
    def test_deps_single_table_upstream(
        self, project_dir, monkeypatch, capture_console
    ):
        """deps <table> shows upstream dependencies."""
        monkeypatch.chdir(project_dir)

        with patch(
            "strata.discovery.discover_definitions",
            return_value=_mock_discovered(),
        ):
            run_cli(["deps", "user_risk"])

        output_str = capture_console.getvalue()
        # user_risk depends on user_features which depends on source_transactions
        assert "user_features" in output_str
        assert "source_transactions" in output_str

    def test_deps_single_table_no_deps(
        self, project_dir, monkeypatch, capture_console
    ):
        """deps on a root table shows 'no dependencies' message."""
        monkeypatch.chdir(project_dir)

        with patch(
            "strata.discovery.discover_definitions",
            return_value=_mock_discovered(),
        ):
            run_cli(["deps", "source_transactions"])

        output_str = capture_console.getvalue()
        assert "no dependencies" in output_str


# ---------------------------------------------------------------------------
# Reverse (downstream)
# ---------------------------------------------------------------------------


class TestDepsReverse:
    def test_deps_reverse(
        self, project_dir, monkeypatch, capture_console
    ):
        """deps <table> --reverse shows downstream dependents."""
        monkeypatch.chdir(project_dir)

        with patch(
            "strata.discovery.discover_definitions",
            return_value=_mock_discovered(),
        ):
            run_cli(["deps", "source_transactions", "--reverse"])

        output_str = capture_console.getvalue()
        # source_transactions has user_features and user_risk downstream
        assert "user_features" in output_str
        assert "user_risk" in output_str


# ---------------------------------------------------------------------------
# --all (full DAG)
# ---------------------------------------------------------------------------


class TestDepsAll:
    def test_deps_all(self, project_dir, monkeypatch, capture_console):
        """deps --all shows the full DAG tree."""
        monkeypatch.chdir(project_dir)

        with patch(
            "strata.discovery.discover_definitions",
            return_value=_mock_discovered(),
        ):
            run_cli(["deps", "--all"])

        output_str = capture_console.getvalue()
        # All three tables should appear
        assert "source_transactions" in output_str
        assert "user_features" in output_str
        assert "user_risk" in output_str
        # Root label should show "DAG"
        assert "DAG" in output_str


# ---------------------------------------------------------------------------
# JSON output
# ---------------------------------------------------------------------------


class TestDepsJson:
    def test_deps_json_single(
        self, project_dir, monkeypatch, capture_console
    ):
        """deps <table> --json outputs valid JSON with dependencies."""
        monkeypatch.chdir(project_dir)

        with patch(
            "strata.discovery.discover_definitions",
            return_value=_mock_discovered(),
        ):
            run_cli(["deps", "user_risk", "--json"])

        result = json.loads(capture_console.getvalue())
        assert result["table"] == "user_risk"
        assert result["direction"] == "upstream"
        assert "user_features" in result["dependencies"]
        assert "source_transactions" in result["dependencies"]

    def test_deps_json_single_reverse(
        self, project_dir, monkeypatch, capture_console
    ):
        """deps <table> --reverse --json shows downstream direction."""
        monkeypatch.chdir(project_dir)

        with patch(
            "strata.discovery.discover_definitions",
            return_value=_mock_discovered(),
        ):
            run_cli(["deps", "source_transactions", "--reverse", "--json"])

        result = json.loads(capture_console.getvalue())
        assert result["table"] == "source_transactions"
        assert result["direction"] == "downstream"
        assert "user_features" in result["dependencies"]
        assert "user_risk" in result["dependencies"]

    def test_deps_json_all(
        self, project_dir, monkeypatch, capture_console
    ):
        """deps --all --json outputs full DAG as JSON."""
        monkeypatch.chdir(project_dir)

        with patch(
            "strata.discovery.discover_definitions",
            return_value=_mock_discovered(),
        ):
            run_cli(["deps", "--all", "--json"])

        result = json.loads(capture_console.getvalue())
        assert "tables" in result
        assert "topological_order" in result
        assert len(result["tables"]) == 3

        # Topological order: source_transactions before user_features before user_risk
        topo = result["topological_order"]
        assert topo.index("source_transactions") < topo.index("user_features")
        assert topo.index("user_features") < topo.index("user_risk")

        # Check node structure
        names = {t["name"] for t in result["tables"]}
        assert names == {"source_transactions", "user_features", "user_risk"}


# ---------------------------------------------------------------------------
# Error cases
# ---------------------------------------------------------------------------


class TestDepsErrors:
    def test_deps_no_args_error(
        self, project_dir, monkeypatch, capture_console
    ):
        """deps with no table and no --all should exit 1."""
        monkeypatch.chdir(project_dir)

        with pytest.raises(SystemExit) as exc_info:
            app(["deps"])

        assert exc_info.value.code == 1

    def test_deps_table_not_found(
        self, project_dir, monkeypatch, capture_console
    ):
        """deps with nonexistent table should exit 1."""
        monkeypatch.chdir(project_dir)

        with patch(
            "strata.discovery.discover_definitions",
            return_value=_mock_discovered(),
        ):
            with pytest.raises(SystemExit) as exc_info:
                app(["deps", "nonexistent_table"])

        assert exc_info.value.code == 1

    def test_deps_both_table_and_all_error(
        self, project_dir, monkeypatch, capture_console
    ):
        """deps with both table name and --all should exit 1."""
        monkeypatch.chdir(project_dir)

        with pytest.raises(SystemExit) as exc_info:
            app(["deps", "user_features", "--all"])

        assert exc_info.value.code == 1
