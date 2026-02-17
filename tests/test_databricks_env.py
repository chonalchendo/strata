"""Tests for env-aware catalog resolution in Databricks backend and settings."""

from __future__ import annotations

import sys
import textwrap
from pathlib import Path
from unittest import mock

import pytest

import strata.infra.backends.databricks.backend as databricks_backend
import strata.infra.backends.databricks.source as databricks_source
import strata.settings as settings


# ---------------------------------------------------------------------------
# Fixture: mock ibis module
# ---------------------------------------------------------------------------


@pytest.fixture()
def mock_ibis() -> mock.MagicMock:
    """Inject a mock ``ibis`` module into sys.modules."""
    ibis_mock = mock.MagicMock()
    ibis_databricks_mock = mock.MagicMock()
    ibis_mock.databricks = ibis_databricks_mock

    originals = {}
    for key in ("ibis", "ibis.databricks"):
        originals[key] = sys.modules.get(key)

    sys.modules["ibis"] = ibis_mock
    sys.modules["ibis.databricks"] = ibis_databricks_mock

    yield ibis_mock

    for key, orig in originals.items():
        if orig is None:
            sys.modules.pop(key, None)
        else:
            sys.modules[key] = orig


# ---------------------------------------------------------------------------
# _qualified_name uses explicit catalog (no env suffix)
# ---------------------------------------------------------------------------


class TestQualifiedName:
    """Verify _qualified_name uses the explicit catalog, not env-suffixed."""

    def test_qualified_name_uses_explicit_catalog(self) -> None:
        """Backend catalog is used directly — env does not affect it."""
        backend = databricks_backend.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="features_dev",
            schema_name="store",
            env="dev",
        )
        assert backend._qualified_name("users") == "features_dev.store.users"

    def test_qualified_name_without_env(self) -> None:
        backend = databricks_backend.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="features",
            schema_name="store",
            env="",
        )
        assert backend._qualified_name("users") == "features.store.users"


# ---------------------------------------------------------------------------
# connect() passes explicit catalog
# ---------------------------------------------------------------------------


class TestConnect:
    """Verify connect() uses the explicit catalog field."""

    def test_connect_uses_explicit_catalog(
        self, mock_ibis: mock.MagicMock
    ) -> None:
        backend = databricks_backend.DatabricksBackend.model_construct(
            kind="databricks",
            host="adb-123.azuredatabricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="features_dev",
            schema_name="store",
            env="dev",
        )
        mock_conn = mock.MagicMock()
        mock_ibis.databricks.connect.return_value = mock_conn

        result = backend.connect()

        mock_ibis.databricks.connect.assert_called_once_with(
            server_hostname="adb-123.azuredatabricks.net",
            http_path="/sql/1.0/warehouses/abc",
            access_token="dapi_test",
            catalog="features_dev",
            database="store",
        )
        assert result is mock_conn


# ---------------------------------------------------------------------------
# register_source resolves source catalog with env
# ---------------------------------------------------------------------------


class TestRegisterSourceWithEnv:
    """Verify register_source applies backend env to source catalogs."""

    def test_register_source_applies_backend_env(self) -> None:
        """Backend env is applied to source catalog when source has no env."""
        backend = databricks_backend.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="features_dev",
            schema_name="store",
            env="dev",
        )
        config = databricks_source.DatabricksSourceConfig(
            catalog="ecommerce",
            schema_name="gold",
            table="fct_events",
        )
        mock_conn = mock.MagicMock()
        backend.register_source(mock_conn, "events", config)

        mock_conn.raw_sql.assert_called_once_with(
            "CREATE OR REPLACE TEMPORARY VIEW events "
            "AS SELECT * FROM ecommerce_dev.gold.fct_events"
        )

    def test_register_source_no_env(self) -> None:
        """Without env, source catalog is used as-is."""
        backend = databricks_backend.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="features",
            schema_name="store",
            env="",
        )
        config = databricks_source.DatabricksSourceConfig(
            catalog="ecommerce",
            schema_name="gold",
            table="fct_events",
        )
        mock_conn = mock.MagicMock()
        backend.register_source(mock_conn, "events", config)

        mock_conn.raw_sql.assert_called_once_with(
            "CREATE OR REPLACE TEMPORARY VIEW events "
            "AS SELECT * FROM ecommerce.gold.fct_events"
        )

    def test_register_source_prefers_source_env(self) -> None:
        """Source-level env takes precedence over backend env."""
        backend = databricks_backend.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="features_dev",
            schema_name="store",
            env="dev",
        )
        config = databricks_source.DatabricksSourceConfig(
            catalog="ecommerce",
            schema_name="gold",
            table="fct_events",
            env="staging",
        )
        mock_conn = mock.MagicMock()
        backend.register_source(mock_conn, "events", config)

        mock_conn.raw_sql.assert_called_once_with(
            "CREATE OR REPLACE TEMPORARY VIEW events "
            "AS SELECT * FROM ecommerce_staging.gold.fct_events"
        )


# ---------------------------------------------------------------------------
# DatabricksSourceConfig._resolved_catalog
# ---------------------------------------------------------------------------


class TestSourceConfigResolvedCatalog:
    """Tests for _resolved_catalog on DatabricksSourceConfig."""

    def test_source_resolved_catalog_with_env(self) -> None:
        config = databricks_source.DatabricksSourceConfig(
            catalog="ecommerce",
            schema_name="gold",
            table="fct_events",
            env="dev",
        )
        assert config._resolved_catalog == "ecommerce_dev"
        assert config.qualified_name == "ecommerce_dev.gold.fct_events"

    def test_source_resolved_catalog_without_env(self) -> None:
        config = databricks_source.DatabricksSourceConfig(
            catalog="ecommerce",
            schema_name="gold",
            table="fct_events",
        )
        assert config._resolved_catalog == "ecommerce"
        assert config.qualified_name == "ecommerce.gold.fct_events"


# ---------------------------------------------------------------------------
# _inject_env_suffix in settings
# ---------------------------------------------------------------------------


class TestInjectEnvSuffix:
    """Tests for _inject_env_suffix helper."""

    def test_inject_into_databricks_backend(self) -> None:
        config_dict = {
            "environments": {
                "dev": {
                    "backend": {"kind": "databricks", "catalog": "features_dev"},
                    "registry": {"kind": "sqlite", "path": "reg.db"},
                }
            }
        }
        settings._inject_env_suffix(config_dict, "dev")
        assert config_dict["environments"]["dev"]["backend"]["env"] == "dev"

    def test_no_inject_when_env_is_none(self) -> None:
        config_dict = {
            "environments": {
                "dev": {
                    "backend": {"kind": "databricks", "catalog": "features_dev"},
                    "registry": {"kind": "sqlite", "path": "reg.db"},
                }
            }
        }
        settings._inject_env_suffix(config_dict, None)
        assert "env" not in config_dict["environments"]["dev"]["backend"]

    def test_no_inject_for_non_databricks(self) -> None:
        config_dict = {
            "environments": {
                "dev": {
                    "backend": {"kind": "duckdb", "path": ".strata/data"},
                    "registry": {"kind": "sqlite", "path": "reg.db"},
                }
            }
        }
        settings._inject_env_suffix(config_dict, "dev")
        assert "env" not in config_dict["environments"]["dev"]["backend"]

    def test_inject_multiple_environments(self) -> None:
        config_dict = {
            "environments": {
                "dev": {
                    "backend": {"kind": "databricks", "catalog": "features_dev"},
                    "registry": {"kind": "sqlite", "path": "reg.db"},
                },
                "local": {
                    "backend": {"kind": "duckdb", "path": ".strata/data"},
                    "registry": {"kind": "sqlite", "path": "reg.db"},
                },
            }
        }
        settings._inject_env_suffix(config_dict, "dev")
        assert config_dict["environments"]["dev"]["backend"]["env"] == "dev"
        assert "env" not in config_dict["environments"]["local"]["backend"]


# ---------------------------------------------------------------------------
# resolve_environment explicit profiles
# ---------------------------------------------------------------------------


class TestResolveEnvironmentExplicit:
    """Tests for explicit environment resolution (no single-env fallback)."""

    def test_selects_matching_environment(self, tmp_path: Path) -> None:
        """--env dev selects the dev environment."""
        yaml = tmp_path / "strata.yaml"
        yaml.write_text(textwrap.dedent("""\
            name: test-project
            default_env: dev
            environments:
              dev:
                registry:
                  kind: sqlite
                  path: reg.db
                backend:
                  kind: duckdb
                  path: .strata/data
                  catalog: features_dev
              prd:
                registry:
                  kind: sqlite
                  path: reg.db
                backend:
                  kind: duckdb
                  path: .strata/data
                  catalog: features_prd
        """))

        s = settings.load_strata_settings(yaml, env="dev")
        assert s.active_env == "dev"

    def test_unknown_env_raises_error(self, tmp_path: Path) -> None:
        """Unknown --env raises EnvironmentNotFoundError."""
        yaml = tmp_path / "strata.yaml"
        yaml.write_text(textwrap.dedent("""\
            name: test-project
            default_env: dev
            environments:
              dev:
                registry:
                  kind: sqlite
                  path: reg.db
                backend:
                  kind: duckdb
                  path: .strata/data
                  catalog: features_dev
              prd:
                registry:
                  kind: sqlite
                  path: reg.db
                backend:
                  kind: duckdb
                  path: .strata/data
                  catalog: features_prd
        """))

        with pytest.raises(Exception, match="staging"):
            settings.load_strata_settings(yaml, env="staging")

    def test_unknown_env_single_env_also_raises(self, tmp_path: Path) -> None:
        """Even with one environment, unknown --env raises error (no fallback)."""
        yaml = tmp_path / "strata.yaml"
        yaml.write_text(textwrap.dedent("""\
            name: test-project
            default_env: prd
            environments:
              prd:
                registry:
                  kind: sqlite
                  path: reg.db
                backend:
                  kind: duckdb
                  path: .strata/data
                  catalog: features
        """))

        with pytest.raises(Exception, match="dev"):
            settings.load_strata_settings(yaml, env="dev")
