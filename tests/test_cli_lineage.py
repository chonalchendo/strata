"""Tests for strata lineage CLI command."""

from __future__ import annotations

import json as json_lib
from datetime import timedelta
from unittest.mock import MagicMock, patch

import pytest

import strata.cli as cli_mod
import strata.core as core
import strata.infra.backends.local.storage as local
import strata.sources as sources
from strata.cli import app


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


def _make_feature_table():
    """Create a real FeatureTable with aggregate features for testing."""
    user_entity = core.Entity(name="user", join_keys=["user_id"])
    txn_source = sources.BatchSource(
        name="transactions",
        config=local.LocalSourceConfig(path="data/transactions.parquet"),
    )

    ft = core.FeatureTable(
        name="user_features",
        source=txn_source,
        entity=user_entity,
        timestamp_field="event_timestamp",
    )
    ft.aggregate(
        name="spend_90d",
        field=core.Field(dtype="float64"),
        column="amount",
        function="sum",
        window=timedelta(days=90),
    )
    ft.aggregate(
        name="txn_count_30d",
        field=core.Field(dtype="int64"),
        column="amount",
        function="count",
        window=timedelta(days=30),
    )
    return ft


def _mock_discovered(ft):
    """Create mock discovered objects from a real FeatureTable."""
    disc = MagicMock()
    disc.kind = "feature_table"
    disc.obj = ft
    disc.name = ft.name
    return [disc]


class TestLineageTableFeature:
    def test_lineage_table_feature(self, project_dir, monkeypatch):
        """strata lineage table.feature traces lineage with Rich output."""
        monkeypatch.chdir(project_dir)

        ft = _make_feature_table()
        discovered = _mock_discovered(ft)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        with patch(
            "strata.discovery.discover_definitions", return_value=discovered
        ):
            with patch.object(cli_mod.console, "print", capture_print):
                run_cli(["lineage", "user_features.spend_90d"])

        # Should contain lineage header and chain elements
        output_text = "\n".join(printed)
        assert "user_features" in output_text
        assert "spend_90d" in output_text
        assert "amount" in output_text or "transactions" in output_text


class TestLineageJson:
    def test_lineage_json(self, project_dir, monkeypatch):
        """strata lineage --json outputs valid JSON."""
        monkeypatch.chdir(project_dir)

        ft = _make_feature_table()
        discovered = _mock_discovered(ft)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        with patch(
            "strata.discovery.discover_definitions", return_value=discovered
        ):
            with patch.object(cli_mod.console, "print", capture_print):
                run_cli(["lineage", "user_features.spend_90d", "--json"])

        # Parse JSON output
        json_output = printed[-1]
        parsed = json_lib.loads(json_output)

        assert parsed["feature"] == "spend_90d"
        assert parsed["table"] == "user_features"
        assert "chain" in parsed
        assert len(parsed["chain"]) == 2
        assert parsed["chain"][0]["column"] == "amount"
        assert parsed["chain"][0]["table"] == "transactions"
        assert parsed["entity_keys"] == ["user_id"]
        assert parsed["timestamp_field"] == "event_timestamp"


class TestLineageTableOnlyListsFeatures:
    def test_lineage_table_only_lists_features(
        self, project_dir, monkeypatch
    ):
        """strata lineage <table> lists available features."""
        monkeypatch.chdir(project_dir)

        ft = _make_feature_table()
        discovered = _mock_discovered(ft)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        with patch(
            "strata.discovery.discover_definitions", return_value=discovered
        ):
            with patch.object(cli_mod.console, "print", capture_print):
                run_cli(["lineage", "user_features"])

        output_text = "\n".join(printed)
        assert "spend_90d" in output_text
        assert "txn_count_30d" in output_text
        assert "strata lineage user_features.<feature>" in output_text

    def test_lineage_table_only_json(self, project_dir, monkeypatch):
        """strata lineage <table> --json lists features as JSON."""
        monkeypatch.chdir(project_dir)

        ft = _make_feature_table()
        discovered = _mock_discovered(ft)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        with patch(
            "strata.discovery.discover_definitions", return_value=discovered
        ):
            with patch.object(cli_mod.console, "print", capture_print):
                run_cli(["lineage", "user_features", "--json"])

        parsed = json_lib.loads(printed[-1])
        assert parsed["table"] == "user_features"
        assert "spend_90d" in parsed["features"]
        assert "txn_count_30d" in parsed["features"]


class TestLineageTableNotFound:
    def test_lineage_table_not_found(self, project_dir, monkeypatch):
        """Error for nonexistent table exits with code 1."""
        monkeypatch.chdir(project_dir)

        ft = _make_feature_table()
        discovered = _mock_discovered(ft)

        with patch(
            "strata.discovery.discover_definitions", return_value=discovered
        ):
            with patch.object(cli_mod.console, "print"):
                with pytest.raises(SystemExit) as exc_info:
                    app(["lineage", "nonexistent_table"])

        assert exc_info.value.code == 1


class TestLineageFeatureNotFound:
    def test_lineage_feature_not_found(self, project_dir, monkeypatch):
        """Error for nonexistent feature exits with code 1."""
        monkeypatch.chdir(project_dir)

        ft = _make_feature_table()
        discovered = _mock_discovered(ft)

        with patch(
            "strata.discovery.discover_definitions", return_value=discovered
        ):
            with patch.object(cli_mod.console, "print"):
                with pytest.raises(SystemExit) as exc_info:
                    app(["lineage", "user_features.nonexistent_feature"])

        assert exc_info.value.code == 1
