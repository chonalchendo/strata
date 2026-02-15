"""Backend portability tests.

Verifies the same feature definitions can target different backend types
purely via strata.yaml configuration. These are fast unit tests that do
not connect to any cloud services.
"""

from __future__ import annotations

from pathlib import Path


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


class TestPortabilityConfig:
    """Each backend type can be configured via strata.yaml."""

    def test_duckdb_config(self, tmp_path):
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

    def test_motherduck_config(self, tmp_path):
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
      kind: motherduck
      token: test_token
      database: mydb
      path: .strata/data
      catalog: features
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        assert isinstance(
            cfg.active_environment.backend, motherduck_mod.MotherDuckBackend
        )

    def test_databricks_config(self, tmp_path):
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
      kind: databricks
      host: test.databricks.net
      token: dapi_test
      http_path: /sql/1.0/warehouses/abc
      catalog: prod
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        assert isinstance(
            cfg.active_environment.backend, databricks_mod.DatabricksBackend
        )


class TestMultiEnvSwitch:
    """Multi-environment config switches backend type cleanly."""

    def test_three_env_switch(self, tmp_path):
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
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)

        # Default: dev = DuckDB
        assert isinstance(cfg.active_environment.backend, duckdb_mod.DuckDBBackend)

        # Switch to team = MotherDuck
        cfg.resolve_environment("team")
        assert isinstance(
            cfg.active_environment.backend, motherduck_mod.MotherDuckBackend
        )

        # Switch to prod = Databricks
        cfg.resolve_environment("prod")
        assert isinstance(
            cfg.active_environment.backend, databricks_mod.DatabricksBackend
        )


class TestStorageOverride:
    """Storage config overrides where data lives."""

    def test_s3_storage(self, tmp_path):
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
      prefix: features
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        storage = cfg.active_environment.storage
        assert isinstance(storage, storage_mod.S3Storage)
        assert storage.table_uri("users") == "s3://my-bucket/features/users"

    def test_gcs_storage(self, tmp_path):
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
      prefix: data
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        storage = cfg.active_environment.storage
        assert isinstance(storage, storage_mod.GCSStorage)
        assert storage.table_uri("users") == "gs://my-gcs-bucket/data/users"


class TestEnvVarResolution:
    """Environment variables resolve via OmegaConf."""

    def test_env_var_in_token(self, tmp_path, monkeypatch):
        monkeypatch.setenv("MY_TOKEN", "secret123")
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
      kind: motherduck
      token: ${oc.env:MY_TOKEN}
      database: mydb
      path: .strata/data
      catalog: features
""",
        )
        cfg = settings_mod.load_strata_settings(path=yaml_path)
        assert cfg.active_environment.backend.token == "secret123"


class TestBuildEngineBackendAcceptance:
    """BuildEngine accepts all backend types via model_construct."""

    def test_duckdb_backend(self, tmp_path):
        import strata.build as build_mod

        backend = duckdb_mod.DuckDBBackend(
            path=str(tmp_path / "data"), catalog="features"
        )
        engine = build_mod.BuildEngine.model_construct(
            backend=backend,
            registry=None,
        )
        assert engine.backend.kind == "duckdb"

    def test_motherduck_backend(self, tmp_path):
        import strata.build as build_mod

        backend = motherduck_mod.MotherDuckBackend.model_construct(
            kind="motherduck",
            token="test",
            database="mydb",
            path=str(tmp_path / "data"),
            catalog="features",
        )
        engine = build_mod.BuildEngine.model_construct(
            backend=backend,
            registry=None,
        )
        assert engine.backend.kind == "motherduck"

    def test_databricks_backend(self):
        import strata.build as build_mod

        backend = databricks_mod.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="prod",
            schema_name="features",
        )
        engine = build_mod.BuildEngine.model_construct(
            backend=backend,
            registry=None,
        )
        assert engine.backend.kind == "databricks"
