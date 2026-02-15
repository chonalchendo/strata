"""Tests for strata history and strata changes CLI commands."""

from __future__ import annotations

import json as json_lib
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

import strata.cli as cli_mod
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


MOCK_HISTORY = [
    {
        "version": 2,
        "timestamp": datetime(2024, 3, 15, 14, 30),
        "operation": "WRITE",
        "operationMetrics": {"numOutputRows": "1200", "numAddedFiles": "1"},
        "operationParameters": {"mode": "Append"},
    },
    {
        "version": 1,
        "timestamp": datetime(2024, 3, 14, 10, 0),
        "operation": "WRITE",
        "operationMetrics": {"numOutputRows": "800", "numAddedFiles": "1"},
        "operationParameters": {"mode": "Append"},
    },
    {
        "version": 0,
        "timestamp": datetime(2024, 3, 13, 9, 0),
        "operation": "CREATE TABLE",
        "operationMetrics": {"numOutputRows": "1000", "numAddedFiles": "1"},
        "operationParameters": {},
    },
]


def _mock_delta_table(history_data=None):
    """Create a mock DeltaTable with history() and load_cdf()."""
    mock_dt = MagicMock()
    mock_dt.history.return_value = history_data or MOCK_HISTORY
    return mock_dt


def _make_cdf_table(rows=None):
    """Create a PyArrow table mimicking CDF output."""
    if rows is None:
        rows = {
            "user_id": [1, 2, 3, 4],
            "amount": [100.0, 200.0, 300.0, 400.0],
            "_change_type": ["insert", "insert", "insert", "insert"],
            "_commit_version": [1, 1, 2, 2],
            "_commit_timestamp": [
                datetime(2024, 3, 14, 10, 0),
                datetime(2024, 3, 14, 10, 0),
                datetime(2024, 3, 15, 14, 30),
                datetime(2024, 3, 15, 14, 30),
            ],
        }
    return pa.table(rows)


class TestHistoryCompact:
    """Test default compact history output."""

    def test_history_compact(self, project_dir, monkeypatch):
        """history should display compact version log."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        mock_dt = _mock_delta_table()
        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(["history", "user_features"])

        # Should mention the table name and version count
        output_text = " ".join(printed)
        assert "user_features" in output_text
        assert "3 versions" in output_text


class TestHistoryDetail:
    """Test --detail history output."""

    def test_history_detail(self, project_dir, monkeypatch):
        """history --detail should show full metadata per version."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        mock_dt = _mock_delta_table()
        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(["history", "user_features", "--detail"])

        output_text = " ".join(printed)
        # Detail mode should show param/metric labels
        assert "param:" in output_text or "metric:" in output_text
        assert "user_features" in output_text


class TestHistoryVersionFilter:
    """Test version-based filtering."""

    def test_history_version_filter(self, project_dir, monkeypatch):
        """history --from-version/--to-version should filter entries."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        mock_dt = _mock_delta_table()
        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(
                [
                    "history",
                    "user_features",
                    "--from-version",
                    "1",
                    "--to-version",
                    "1",
                    "--json",
                ]
            )

        # Find the JSON output and parse it
        json_output = None
        for line in printed:
            try:
                parsed = json_lib.loads(line)
                if "versions" in parsed:
                    json_output = parsed
                    break
            except (json_lib.JSONDecodeError, ValueError):
                continue

        assert json_output is not None
        assert len(json_output["versions"]) == 1
        assert json_output["versions"][0]["version"] == 1


class TestHistoryJson:
    """Test JSON output mode."""

    def test_history_json(self, project_dir, monkeypatch):
        """history --json should output valid JSON."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        mock_dt = _mock_delta_table()
        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(["history", "user_features", "--json"])

        # Parse JSON output
        json_output = None
        for line in printed:
            try:
                parsed = json_lib.loads(line)
                if "versions" in parsed:
                    json_output = parsed
                    break
            except (json_lib.JSONDecodeError, ValueError):
                continue

        assert json_output is not None
        assert json_output["table"] == "user_features"
        assert len(json_output["versions"]) == 3
        assert json_output["versions"][0]["version"] == 2
        assert json_output["versions"][0]["operation"] == "WRITE"
        assert json_output["versions"][0]["timestamp"] is not None


class TestHistoryNotDelta:
    """Test error for non-Delta tables."""

    def test_history_not_delta(self, project_dir, monkeypatch):
        """history should show message for non-Delta tables."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        mock_dl = MagicMock()
        mock_dl.DeltaTable.is_deltatable.return_value = False

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(["history", "user_features"])

        output_text = " ".join(printed)
        assert "not stored in Delta format" in output_text


class TestHistoryTimeFilter:
    """Test time-based filtering."""

    def test_history_since_filter(self, project_dir, monkeypatch):
        """history --since should filter entries by timestamp."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        mock_dt = _mock_delta_table()
        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            # Only entries from 2024-03-14 onward (should exclude v0 at 2024-03-13)
            run_cli(
                ["history", "user_features", "--since", "2024-03-14", "--json"]
            )

        json_output = None
        for line in printed:
            try:
                parsed = json_lib.loads(line)
                if "versions" in parsed:
                    json_output = parsed
                    break
            except (json_lib.JSONDecodeError, ValueError):
                continue

        assert json_output is not None
        assert len(json_output["versions"]) == 2
        # v0 (2024-03-13) should be filtered out
        versions = [v["version"] for v in json_output["versions"]]
        assert 0 not in versions


class TestChangesSummary:
    """Test default CDC summary output."""

    def test_changes_summary(self, project_dir, monkeypatch):
        """changes should display CDC summary counts."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        cdf_table = _make_cdf_table()
        mock_reader = MagicMock()
        mock_reader.read_all.return_value = cdf_table

        mock_dt = MagicMock()
        mock_dt.load_cdf.return_value = mock_reader

        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(["changes", "user_features"])

        output_text = " ".join(printed)
        assert "user_features" in output_text
        assert "inserts" in output_text


class TestChangesJson:
    """Test JSON output mode for changes."""

    def test_changes_json(self, project_dir, monkeypatch):
        """changes --json should output valid JSON with summary."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        cdf_table = _make_cdf_table()
        mock_reader = MagicMock()
        mock_reader.read_all.return_value = cdf_table

        mock_dt = MagicMock()
        mock_dt.load_cdf.return_value = mock_reader

        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(["changes", "user_features", "--json"])

        json_output = None
        for line in printed:
            try:
                parsed = json_lib.loads(line)
                if "versions" in parsed:
                    json_output = parsed
                    break
            except (json_lib.JSONDecodeError, ValueError):
                continue

        assert json_output is not None
        assert json_output["table"] == "user_features"
        assert len(json_output["versions"]) == 2  # versions 1 and 2
        for v in json_output["versions"]:
            assert "inserts" in v
            assert "updates" in v
            assert "deletes" in v


class TestChangesCdfNotEnabled:
    """Test error when CDF is not enabled."""

    def test_changes_cdf_not_enabled(self, project_dir, monkeypatch):
        """changes should show error when CDF is not enabled."""
        monkeypatch.chdir(project_dir)

        mock_dt = MagicMock()
        mock_dt.load_cdf.side_effect = Exception(
            "Change Data Feed is not enabled for this table"
        )

        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print"),
        ):
            with pytest.raises(SystemExit) as exc_info:
                app(["changes", "user_features"])

        assert exc_info.value.code == 1


class TestChangesRows:
    """Test --rows mode for changes."""

    def test_changes_rows_json(self, project_dir, monkeypatch):
        """changes --rows --json should output actual row data."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        cdf_table = _make_cdf_table()
        mock_reader = MagicMock()
        mock_reader.read_all.return_value = cdf_table

        mock_dt = MagicMock()
        mock_dt.load_cdf.return_value = mock_reader

        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(["changes", "user_features", "--rows", "--json"])

        json_output = None
        for line in printed:
            try:
                parsed = json_lib.loads(line)
                if "rows" in parsed:
                    json_output = parsed
                    break
            except (json_lib.JSONDecodeError, ValueError):
                continue

        assert json_output is not None
        assert json_output["table"] == "user_features"
        assert json_output["total"] == 4
        assert len(json_output["rows"]) == 4
        assert "_change_type" in json_output["rows"][0]

    def test_changes_rows_limit(self, project_dir, monkeypatch):
        """changes --rows --limit should cap output rows."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        cdf_table = _make_cdf_table()
        mock_reader = MagicMock()
        mock_reader.read_all.return_value = cdf_table

        mock_dt = MagicMock()
        mock_dt.load_cdf.return_value = mock_reader

        mock_dl = MagicMock()
        mock_dl.DeltaTable.return_value = mock_dt
        mock_dl.DeltaTable.is_deltatable.return_value = True

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(
                [
                    "changes",
                    "user_features",
                    "--rows",
                    "--limit",
                    "2",
                    "--json",
                ]
            )

        json_output = None
        for line in printed:
            try:
                parsed = json_lib.loads(line)
                if "rows" in parsed:
                    json_output = parsed
                    break
            except (json_lib.JSONDecodeError, ValueError):
                continue

        assert json_output is not None
        assert json_output["total"] == 4
        assert json_output["limit"] == 2
        assert len(json_output["rows"]) == 2


class TestChangesNotDelta:
    """Test error for non-Delta tables in changes command."""

    def test_changes_not_delta(self, project_dir, monkeypatch):
        """changes should show message for non-Delta tables."""
        monkeypatch.chdir(project_dir)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        mock_dl = MagicMock()
        mock_dl.DeltaTable.is_deltatable.return_value = False

        with (
            patch.object(
                cli_mod,
                "_resolve_delta_table_path",
                return_value=Path("/fake/path"),
            ),
            patch.dict("sys.modules", {"deltalake": mock_dl}),
            patch.object(cli_mod.console, "print", capture_print),
        ):
            run_cli(["changes", "user_features"])

        output_text = " ".join(printed)
        assert "not stored in Delta format" in output_text


class TestResolveDeltaTablePath:
    """Test _resolve_delta_table_path helper."""

    def test_resolve_missing_data(self, project_dir, monkeypatch):
        """Should raise StrataError when table data doesn't exist."""
        monkeypatch.chdir(project_dir)

        import strata.errors as errors
        import strata.settings as settings_mod

        strata_settings = settings_mod.load_strata_settings()

        with pytest.raises(errors.StrataError, match="No built data found"):
            cli_mod._resolve_delta_table_path(
                "nonexistent_table", strata_settings
            )


class TestHelpers:
    """Test helper functions."""

    def test_format_row_count_output_rows(self):
        """Should format numOutputRows correctly."""
        result = cli_mod._format_row_count({"numOutputRows": "1200"})
        assert result == "+1,200 rows"

    def test_format_row_count_updated_rows(self):
        """Should format numTargetRowsUpdated with ~ prefix."""
        result = cli_mod._format_row_count({"numTargetRowsUpdated": "500"})
        assert result == "~500 rows"

    def test_format_row_count_empty(self):
        """Should return empty string for empty metrics."""
        assert cli_mod._format_row_count({}) == ""
        assert cli_mod._format_row_count(None) == ""

    def test_parse_timestamp_filter_date(self):
        """Should parse YYYY-MM-DD format."""
        result = cli_mod._parse_timestamp_filter("2024-03-15")
        assert result == datetime(2024, 3, 15)

    def test_parse_timestamp_filter_iso(self):
        """Should parse ISO 8601 format."""
        result = cli_mod._parse_timestamp_filter("2024-03-15T14:30:00")
        assert result == datetime(2024, 3, 15, 14, 30, 0)

    def test_parse_timestamp_filter_invalid(self):
        """Should exit with code 1 for invalid timestamps."""
        with patch.object(cli_mod.console, "print"):
            with pytest.raises(SystemExit) as exc_info:
                cli_mod._parse_timestamp_filter("not-a-date")
        assert exc_info.value.code == 1
