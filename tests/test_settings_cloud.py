"""Tests for loading strata.yaml with cloud backend configurations."""

from __future__ import annotations

from pathlib import Path

import pytest

import strata.infra as infra
import strata.infra.backends.databricks as databricks_mod
import strata.infra.backends.duckdb as duckdb_mod
import strata.infra.backends.motherduck as motherduck_mod
import strata.infra.storage as storage_mod
import strata.settings as settings_mod


def _write_yaml(path: Path, content: str) -> Path:
    """Write strata.yaml content and return its path."""
    yaml_path = path / "strata.yaml"
    yaml_path.write_text(content)
    return yaml_path


class TestMotherDuckSettings:
    """Test loading strata.yaml with MotherDuck backend."""

    def test_motherduck_env(self, tmp_path):
        """MotherDuck backend parses from strata.yaml."""
        yaml_path = _write_yaml(
            tmp_path,
            """\
name: test-project
default_env: team
environments:
  team:
    registry:
      kind: sqlite
      path: .strata/registry.db
    backend:
      kind: motherduck
      token: test_token_123
      database: mydb
      path: .strata/data
      catalog: features
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        backend = cfg.active_environment.backend
        assert isinstance(backend, motherduck_mod.MotherDuckBackend)
        assert backend.token == "test_token_123"
        assert backend.database == "mydb"

    def test_motherduck_env_var_token(self, tmp_path, monkeypatch):
        """OmegaConf resolves ${oc.env:MOTHERDUCK_TOKEN} from environment."""
        monkeypatch.setenv("MOTHERDUCK_TOKEN", "resolved_token")
        yaml_path = _write_yaml(
            tmp_path,
            """\
name: test-project
default_env: team
environments:
  team:
    registry:
      kind: sqlite
      path: .strata/registry.db
    backend:
      kind: motherduck
      token: ${oc.env:MOTHERDUCK_TOKEN}
      database: mydb
      path: .strata/data
      catalog: features
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        assert cfg.active_environment.backend.token == "resolved_token"


class TestDatabricksSettings:
    """Test loading strata.yaml with Databricks backend."""

    def test_databricks_env(self, tmp_path):
        """Databricks backend parses from strata.yaml."""
        yaml_path = _write_yaml(
            tmp_path,
            """\
name: test-project
default_env: prod
environments:
  prod:
    registry:
      kind: sqlite
      path: .strata/registry.db
    backend:
      kind: databricks
      host: test.databricks.net
      token: dapi_test
      http_path: /sql/1.0/warehouses/abc
      catalog: production
      schema_name: features
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        backend = cfg.active_environment.backend
        assert isinstance(backend, databricks_mod.DatabricksBackend)
        assert backend.host == "test.databricks.net"
        assert backend.catalog == "production"
        assert backend.schema_name == "features"


class TestStorageSettings:
    """Test loading strata.yaml with storage configuration."""

    def test_s3_storage(self, tmp_path):
        """S3 storage config parses from strata.yaml."""
        yaml_path = _write_yaml(
            tmp_path,
            """\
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
    storage:
      kind: s3
      bucket: my-bucket
      prefix: features/dev
      region: us-east-1
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        storage = cfg.active_environment.storage
        assert isinstance(storage, storage_mod.S3Storage)
        assert storage.bucket == "my-bucket"
        assert storage.prefix == "features/dev"
        assert storage.region == "us-east-1"

    def test_gcs_storage(self, tmp_path):
        """GCS storage config parses from strata.yaml."""
        yaml_path = _write_yaml(
            tmp_path,
            """\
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
    storage:
      kind: gcs
      bucket: my-gcs-bucket
      prefix: features
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        storage = cfg.active_environment.storage
        assert isinstance(storage, storage_mod.GCSStorage)
        assert storage.bucket == "my-gcs-bucket"


class TestMultiEnvironment:
    """Test multi-environment config with different backend types."""

    def test_multi_env_switch(self, tmp_path):
        """Switching env resolves correct backend type."""
        yaml_path = _write_yaml(
            tmp_path,
            """\
name: test-project
default_env: dev
environments:
  dev:
    registry:
      kind: sqlite
      path: .strata/dev/registry.db
    backend:
      kind: duckdb
      path: .strata/dev/data
      catalog: features

  team:
    registry:
      kind: sqlite
      path: .strata/team/registry.db
    backend:
      kind: motherduck
      token: md_token
      database: teamdb
      path: .strata/team/data
      catalog: features

  prod:
    registry:
      kind: sqlite
      path: .strata/prod/registry.db
    backend:
      kind: databricks
      host: prod.databricks.net
      token: dapi_prod
      http_path: /sql/1.0/warehouses/prod
      catalog: production
      schema_name: features
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path, env="dev")
        assert isinstance(cfg.active_environment.backend, duckdb_mod.DuckDBBackend)

        cfg.resolve_environment("team")
        assert isinstance(
            cfg.active_environment.backend, motherduck_mod.MotherDuckBackend
        )

        cfg.resolve_environment("prod")
        assert isinstance(
            cfg.active_environment.backend, databricks_mod.DatabricksBackend
        )


class TestBackwardCompatibility:
    """Ensure existing DuckDB-only configs still work."""

    def test_duckdb_only_no_storage(self, tmp_path):
        """Existing strata.yaml without storage field loads correctly."""
        yaml_path = _write_yaml(
            tmp_path,
            """\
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
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        assert isinstance(cfg.active_environment.backend, duckdb_mod.DuckDBBackend)
        assert cfg.active_environment.storage is None
        assert cfg.active_environment.online_store is None
