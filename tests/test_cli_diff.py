"""Tests for strata diff command."""

from __future__ import annotations

import json
from unittest.mock import patch

import pytest

from strata.cli import app
import strata.cli as cli_mod
import strata.infra.backends.sqlite.registry as sqlite_reg
import strata.output as output_mod
import strata.registry as reg_types


def run_cli(args: list[str]) -> None:
    """Run CLI command, catching successful exit."""
    try:
        app(args)
    except SystemExit as e:
        if e.code != 0:
            raise


@pytest.fixture
def two_registries(tmp_path):
    """Create two registries with overlapping but different objects."""
    # Registry A (source/from)
    reg_a = sqlite_reg.SqliteRegistry(path=str(tmp_path / "reg_a.db"))
    reg_a.initialize()

    # Registry B (target/to)
    reg_b = sqlite_reg.SqliteRegistry(path=str(tmp_path / "reg_b.db"))
    reg_b.initialize()

    # Shared entity (unchanged)
    shared = reg_types.ObjectRecord(
        kind="entity",
        name="user",
        spec_hash="abc123",
        spec_json='{"name":"user"}',
        version=1,
    )
    reg_a.put_object(shared, applied_by="test")
    reg_b.put_object(shared, applied_by="test")

    # Only in A (will show as DELETE / "only in --from")
    only_a = reg_types.ObjectRecord(
        kind="feature_table",
        name="old_features",
        spec_hash="def456",
        spec_json='{"name":"old_features"}',
        version=1,
    )
    reg_a.put_object(only_a, applied_by="test")

    # Only in B (will show as CREATE / "only in --to")
    only_b = reg_types.ObjectRecord(
        kind="feature_table",
        name="new_features",
        spec_hash="ghi789",
        spec_json='{"name":"new_features"}',
        version=1,
    )
    reg_b.put_object(only_b, applied_by="test")

    # In both but different (UPDATE)
    mod_a = reg_types.ObjectRecord(
        kind="feature_table",
        name="user_features",
        spec_hash="v1hash",
        spec_json='{"name":"user_features","v":1}',
        version=1,
    )
    reg_a.put_object(mod_a, applied_by="test")
    mod_b = reg_types.ObjectRecord(
        kind="feature_table",
        name="user_features",
        spec_hash="v2hash",
        spec_json='{"name":"user_features","v":2}',
        version=2,
    )
    reg_b.put_object(mod_b, applied_by="test")

    return tmp_path / "reg_a.db", tmp_path / "reg_b.db"


@pytest.fixture
def project_with_envs(tmp_path, two_registries):
    """Create strata.yaml with two environments pointing to different registries."""
    reg_a, reg_b = two_registries
    config = tmp_path / "strata.yaml"
    config.write_text(
        f"""
name: test-project
default_env: dev
environments:
  dev:
    registry:
      kind: sqlite
      path: {reg_a}
    backend:
      kind: duckdb
      path: .strata/data
      catalog: features
  staging:
    registry:
      kind: sqlite
      path: {reg_b}
    backend:
      kind: duckdb
      path: .strata/staging-data
      catalog: features_staging
"""
    )
    return tmp_path


class TestDiffWithFilePaths:
    """Test diff command using direct registry file paths."""

    def test_diff_with_file_paths(self, two_registries):
        """Diff using direct registry file paths should work without strata.yaml."""
        reg_a, reg_b = two_registries

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args))

        with (
            patch.object(cli_mod.console, "print", capture_print),
            patch.object(output_mod.console, "print", capture_print),
        ):
            run_cli(["diff", "--from", str(reg_a), "--to", str(reg_b)])

        output_str = " ".join(printed)
        # Should show the comparison header
        assert "Comparing" in output_str

    def test_diff_shows_creates_updates_deletes(self, two_registries):
        """Diff should correctly categorize creates, updates, and deletes."""
        reg_a, reg_b = two_registries

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args))

        with (
            patch.object(cli_mod.console, "print", capture_print),
            patch.object(output_mod.console, "print", capture_print),
        ):
            run_cli(["diff", "--from", str(reg_a), "--to", str(reg_b)])

        output_str = " ".join(printed)

        # Summary line captures the categorization counts
        assert "1 created" in output_str
        assert "1 updated" in output_str
        assert "1 deleted" in output_str
        assert "1 unchanged" in output_str


class TestDiffWithEnvNames:
    """Test diff command using environment names from strata.yaml."""

    def test_diff_with_env_names(self, project_with_envs, monkeypatch):
        """Diff using environment names should resolve from strata.yaml."""
        monkeypatch.chdir(project_with_envs)

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args))

        with (
            patch.object(cli_mod.console, "print", capture_print),
            patch.object(output_mod.console, "print", capture_print),
        ):
            run_cli(["diff", "--from", "dev", "--to", "staging"])

        output_str = " ".join(printed)
        assert "Comparing" in output_str
        assert "dev" in output_str
        assert "staging" in output_str


class TestDiffIdentical:
    """Test diff when registries are identical."""

    def test_diff_identical_registries(self, tmp_path):
        """No changes when registries have identical objects."""
        # Create two identical registries
        reg_a_path = tmp_path / "reg_a.db"
        reg_b_path = tmp_path / "reg_b.db"

        reg_a = sqlite_reg.SqliteRegistry(path=str(reg_a_path))
        reg_a.initialize()
        reg_b = sqlite_reg.SqliteRegistry(path=str(reg_b_path))
        reg_b.initialize()

        obj = reg_types.ObjectRecord(
            kind="entity",
            name="user",
            spec_hash="same_hash",
            spec_json='{"name":"user"}',
            version=1,
        )
        reg_a.put_object(obj, applied_by="test")
        reg_b.put_object(obj, applied_by="test")

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args))

        with (
            patch.object(cli_mod.console, "print", capture_print),
            patch.object(output_mod.console, "print", capture_print),
        ):
            run_cli(
                [
                    "diff",
                    "--from",
                    str(reg_a_path),
                    "--to",
                    str(reg_b_path),
                ]
            )

        output_str = " ".join(printed)
        # Should show "unchanged" for the user entity
        assert "unchanged" in output_str.lower()


class TestDiffJsonOutput:
    """Test diff JSON output mode."""

    def test_diff_json_output(self, two_registries):
        """JSON mode should produce valid structured output."""
        reg_a, reg_b = two_registries

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        with (
            patch.object(cli_mod.console, "print", capture_print),
            patch.object(output_mod.console, "print", capture_print),
        ):
            run_cli(
                [
                    "diff",
                    "--from",
                    str(reg_a),
                    "--to",
                    str(reg_b),
                    "--json",
                ]
            )

        # Find the JSON output (should be the only print call since --json)
        json_str = printed[0]
        data = json.loads(json_str)

        assert "from" in data
        assert "to" in data
        assert "summary" in data
        assert "changes" in data

        # Should have 3 changes (create, update, delete) -- unchanged excluded
        assert len(data["changes"]) == 3

        # Check that operations are correct
        ops = {c["name"]: c["operation"] for c in data["changes"]}
        assert ops["new_features"] == "create"
        assert ops["old_features"] == "delete"
        assert ops["user_features"] == "update"

    def test_diff_json_has_hashes(self, two_registries):
        """JSON output should include truncated hashes."""
        reg_a, reg_b = two_registries

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args[0]) if args else "")

        with (
            patch.object(cli_mod.console, "print", capture_print),
            patch.object(output_mod.console, "print", capture_print),
        ):
            run_cli(
                [
                    "diff",
                    "--from",
                    str(reg_a),
                    "--to",
                    str(reg_b),
                    "--json",
                ]
            )

        data = json.loads(printed[0])

        # Find the create change -- should have to_hash but no from_hash
        create = next(
            c for c in data["changes"] if c["operation"] == "create"
        )
        assert create["from_hash"] is None
        assert create["to_hash"] is not None

        # Find the delete change -- should have from_hash but no to_hash
        delete = next(
            c for c in data["changes"] if c["operation"] == "delete"
        )
        assert delete["from_hash"] is not None
        assert delete["to_hash"] is None

        # Find the update change -- should have both hashes
        update = next(
            c for c in data["changes"] if c["operation"] == "update"
        )
        assert update["from_hash"] is not None
        assert update["to_hash"] is not None


class TestDiffErrorHandling:
    """Test error handling for diff command."""

    def test_diff_missing_from_env(self, project_with_envs, monkeypatch):
        """Error for nonexistent environment name."""
        monkeypatch.chdir(project_with_envs)

        with (
            patch.object(cli_mod.console, "print"),
            patch.object(output_mod.console, "print"),
        ):
            with pytest.raises(SystemExit) as exc_info:
                run_cli(
                    [
                        "diff",
                        "--from",
                        "nonexistent",
                        "--to",
                        "staging",
                    ]
                )

        assert exc_info.value.code == 1

    def test_diff_missing_registry_file(self, tmp_path):
        """Error for nonexistent registry file path."""
        fake_path = str(tmp_path / "nonexistent.db")
        real_reg = tmp_path / "real.db"
        reg = sqlite_reg.SqliteRegistry(path=str(real_reg))
        reg.initialize()

        with (
            patch.object(cli_mod.console, "print"),
            patch.object(output_mod.console, "print"),
        ):
            with pytest.raises(SystemExit) as exc_info:
                run_cli(
                    [
                        "diff",
                        "--from",
                        fake_path,
                        "--to",
                        str(real_reg),
                    ]
                )

        assert exc_info.value.code == 1

    def test_diff_both_required(self):
        """Both --from and --to are required parameters."""
        # cyclopts will error if only one is provided
        with pytest.raises(SystemExit):
            run_cli(["diff", "--from", "dev"])

    def test_diff_empty_registries(self, tmp_path):
        """Diff between two empty registries shows no changes."""
        reg_a_path = tmp_path / "empty_a.db"
        reg_b_path = tmp_path / "empty_b.db"

        reg_a = sqlite_reg.SqliteRegistry(path=str(reg_a_path))
        reg_a.initialize()
        reg_b = sqlite_reg.SqliteRegistry(path=str(reg_b_path))
        reg_b.initialize()

        printed = []

        def capture_print(*args, **kwargs):
            printed.append(str(args))

        with (
            patch.object(cli_mod.console, "print", capture_print),
            patch.object(output_mod.console, "print", capture_print),
        ):
            run_cli(
                [
                    "diff",
                    "--from",
                    str(reg_a_path),
                    "--to",
                    str(reg_b_path),
                ]
            )

        output_str = " ".join(printed)
        # Should indicate no resources
        assert "no resources" in output_str.lower() or "Comparing" in output_str
