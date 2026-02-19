"""Tests for the Databricks backend and source configuration."""

from __future__ import annotations

import sys
from unittest import mock

import pydantic as pdt
import pyarrow as pa
import pytest

import strata.infra.backends.databricks as databricks_mod
import strata.infra.backends.databricks.backend as databricks_backend
import strata.infra.backends.databricks.source as databricks_source
import strata.infra.backends.base as base
import strata.formats as formats


# ---------------------------------------------------------------------------
# Fixture: mock ibis module for tests that call connect()/write_table()
# ---------------------------------------------------------------------------


@pytest.fixture()
def mock_ibis() -> mock.MagicMock:
    """Inject a mock ``ibis`` module into sys.modules.

    This allows ``import ibis`` inside DatabricksBackend methods to
    resolve without the actual ibis package (or databricks-sql-connector)
    being installed.

    Yields the mock ibis module so tests can configure return values
    on ``ibis.databricks.connect``.
    """
    ibis_mock = mock.MagicMock()
    ibis_databricks_mock = mock.MagicMock()
    ibis_mock.databricks = ibis_databricks_mock

    # Store originals to restore later
    originals = {}
    for key in ("ibis", "ibis.databricks"):
        originals[key] = sys.modules.get(key)

    sys.modules["ibis"] = ibis_mock
    sys.modules["ibis.databricks"] = ibis_databricks_mock

    yield ibis_mock

    # Restore original state
    for key, orig in originals.items():
        if orig is None:
            sys.modules.pop(key, None)
        else:
            sys.modules[key] = orig


# ---------------------------------------------------------------------------
# DatabricksBackend config validation
# ---------------------------------------------------------------------------


class TestDatabricksConfig:
    """Config validation for DatabricksBackend."""

    def test_config_basic(self) -> None:
        """Create DatabricksBackend with required fields and verify values."""
        backend = databricks_mod.DatabricksBackend.model_construct(
            kind="databricks",
            host="adb-123.azuredatabricks.net",
            token="dapi_test_token",
            http_path="/sql/1.0/warehouses/abc",
            catalog="production",
            schema_name="features",
        )
        assert backend.kind == "databricks"
        assert backend.host == "adb-123.azuredatabricks.net"
        assert backend.token == "dapi_test_token"
        assert backend.http_path == "/sql/1.0/warehouses/abc"
        assert backend.catalog == "production"
        assert backend.schema_name == "features"

    def test_config_default_schema(self) -> None:
        """Verify schema_name defaults to 'default'."""
        backend = databricks_mod.DatabricksBackend(
            kind="databricks",
            host="adb-123.azuredatabricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="prod",
        )
        assert backend.schema_name == "default"

    def test_config_default_format(self) -> None:
        """Verify format defaults to DeltaFormat."""
        backend = databricks_mod.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="prod",
            schema_name="default",
        )
        assert isinstance(backend.format, formats.DeltaFormat)

    def test_config_frozen(self) -> None:
        """Verify model is frozen (immutable)."""
        backend = databricks_mod.DatabricksBackend(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="prod",
        )
        with pytest.raises(pdt.ValidationError):
            backend.host = "new-host.databricks.net"

    def test_config_extra_forbid(self) -> None:
        """Verify extra fields are rejected."""
        with pytest.raises(pdt.ValidationError, match="extra_field"):
            databricks_mod.DatabricksBackend(
                kind="databricks",
                host="test.databricks.net",
                token="dapi_test",
                http_path="/sql/1.0/warehouses/abc",
                catalog="prod",
                extra_field="not_allowed",
            )

    def test_qualified_name(self) -> None:
        """Verify _qualified_name returns catalog.schema.table."""
        backend = databricks_mod.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="analytics",
            schema_name="features",
        )
        assert backend._qualified_name("users") == "analytics.features.users"
        assert (
            backend._qualified_name("transactions")
            == "analytics.features.transactions"
        )

    def test_qualified_name_default_schema(self) -> None:
        """Verify _qualified_name works with default schema."""
        backend = databricks_mod.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="prod",
            schema_name="default",
        )
        assert backend._qualified_name("events") == "prod.default.events"


# ---------------------------------------------------------------------------
# DatabricksSourceConfig
# ---------------------------------------------------------------------------


class TestDatabricksSourceConfig:
    """Tests for DatabricksSourceConfig."""

    def test_source_config_basic(self) -> None:
        """Create DatabricksSourceConfig and verify fields."""
        config = databricks_source.DatabricksSourceConfig(
            catalog="production",
            schema_name="raw",
            table="transactions",
        )
        assert config.catalog == "production"
        assert config.schema_name == "raw"
        assert config.table == "transactions"

    def test_source_config_qualified_name(self) -> None:
        """Verify qualified_name property returns correct path."""
        config = databricks_source.DatabricksSourceConfig(
            catalog="analytics",
            schema_name="staging",
            table="orders",
        )
        assert config.qualified_name == "analytics.staging.orders"

    def test_source_config_frozen(self) -> None:
        """Verify source config is frozen."""
        config = databricks_source.DatabricksSourceConfig(
            catalog="prod",
            schema_name="raw",
            table="events",
        )
        with pytest.raises(pdt.ValidationError):
            config.catalog = "staging"

    def test_source_config_extra_forbid(self) -> None:
        """Verify extra fields are rejected on source config."""
        with pytest.raises(pdt.ValidationError):
            databricks_source.DatabricksSourceConfig(
                catalog="prod",
                schema_name="raw",
                table="events",
                extra="not_allowed",
            )

    def test_source_config_inherits_base(self) -> None:
        """Verify DatabricksSourceConfig inherits from BaseSourceConfig."""
        config = databricks_source.DatabricksSourceConfig(
            catalog="prod",
            schema_name="raw",
            table="events",
        )
        assert isinstance(config, base.BaseSourceConfig)


# ---------------------------------------------------------------------------
# Method parity
# ---------------------------------------------------------------------------


class TestDatabricksMethodParity:
    """Verify DatabricksBackend implements all BaseBackend methods."""

    def test_has_all_backend_methods(self) -> None:
        """DatabricksBackend has all methods from BaseBackend."""
        backend_methods = {
            "connect",
            "register_source",
            "execute",
            "write_table",
            "read_table",
            "drop_table",
            "delete_range",
            "table_exists",
        }
        for method in backend_methods:
            assert hasattr(
                databricks_backend.DatabricksBackend, method
            ), f"Missing method: {method}"
            # Verify it is actually overridden (not just inherited)
            parent = getattr(base.BaseBackend, method)
            child = getattr(databricks_backend.DatabricksBackend, method)
            assert child is not parent, (
                f"Method {method} is not overridden in DatabricksBackend"
            )

    def test_inherits_base_backend(self) -> None:
        """DatabricksBackend inherits from BaseBackend."""
        assert issubclass(
            databricks_backend.DatabricksBackend, base.BaseBackend
        )


# ---------------------------------------------------------------------------
# Connection tests (mocked)
# ---------------------------------------------------------------------------


class TestDatabricksConnect:
    """Verify connect() passes correct params to ibis.databricks.connect."""

    def test_connect_calls_ibis(self, mock_ibis: mock.MagicMock) -> None:
        """Mock ibis.databricks.connect and verify params."""
        backend = databricks_mod.DatabricksBackend.model_construct(
            kind="databricks",
            host="adb-123.azuredatabricks.net",
            token="dapi_test_token",
            http_path="/sql/1.0/warehouses/abc",
            catalog="production",
            schema_name="features",
        )

        mock_conn = mock.MagicMock()
        mock_ibis.databricks.connect.return_value = mock_conn

        result = backend.connect()

        mock_ibis.databricks.connect.assert_called_once_with(
            server_hostname="adb-123.azuredatabricks.net",
            http_path="/sql/1.0/warehouses/abc",
            access_token="dapi_test_token",
            catalog="production",
            database="features",
        )
        assert result is mock_conn


# ---------------------------------------------------------------------------
# Write mode tests (mocked)
# ---------------------------------------------------------------------------


class TestDatabricksWriteModes:
    """Verify write_table calls correct SQL for each mode."""

    def _make_backend(self) -> databricks_mod.DatabricksBackend:
        return databricks_mod.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="prod",
            schema_name="features",
        )

    def test_write_overwrite_uses_staging_and_ctas(
        self, mock_ibis: mock.MagicMock
    ) -> None:
        """Verify write_table with mode='overwrite' uses staging + CTAS."""
        backend = self._make_backend()
        data = pa.table({"user_id": [1, 2], "score": [0.5, 0.8]})
        mock_conn = mock.MagicMock()
        mock_ibis.databricks.connect.return_value = mock_conn

        backend.write_table("users", data, mode="overwrite")

        # Staging table → CTAS with qualified name → drop staging
        mock_conn.create_table.assert_called_once_with(
            "__strata_staging_users", obj=data, overwrite=True
        )
        mock_conn.raw_sql.assert_called_once_with(
            "CREATE OR REPLACE TABLE prod.features.users "
            "AS SELECT * FROM __strata_staging_users"
        )
        mock_conn.drop_table.assert_called_once_with(
            "__strata_staging_users", force=True
        )

    def test_write_append_uses_insert_into(
        self, mock_ibis: mock.MagicMock
    ) -> None:
        """Verify write_table with mode='append' uses INSERT INTO."""
        backend = self._make_backend()
        data = pa.table({"user_id": [3], "score": [0.9]})
        mock_conn = mock.MagicMock()
        mock_ibis.databricks.connect.return_value = mock_conn

        backend.write_table("users", data, mode="append")

        # Should create staging table, INSERT INTO, then drop staging
        mock_conn.create_table.assert_called_once_with(
            "__strata_staging_users", obj=data, overwrite=True
        )
        mock_conn.raw_sql.assert_called_once_with(
            "INSERT INTO prod.features.users "
            "SELECT * FROM __strata_staging_users"
        )
        mock_conn.drop_table.assert_called_once_with(
            "__strata_staging_users", force=True
        )

    def test_write_merge_constructs_sql(
        self, mock_ibis: mock.MagicMock
    ) -> None:
        """Verify write_table with mode='merge' constructs MERGE SQL."""
        backend = self._make_backend()
        data = pa.table({"user_id": [1], "score": [0.99]})
        mock_conn = mock.MagicMock()
        mock_ibis.databricks.connect.return_value = mock_conn

        backend.write_table(
            "users", data, mode="merge", merge_keys=["user_id"]
        )

        # Should create staging table, MERGE, then drop staging
        mock_conn.create_table.assert_called_once_with(
            "__strata_staging_users", obj=data, overwrite=True
        )

        # Find the MERGE call in raw_sql calls
        merge_call = mock_conn.raw_sql.call_args_list[0]
        merge_sql = merge_call[0][0]
        assert "MERGE INTO prod.features.users AS target" in merge_sql
        assert "USING __strata_staging_users AS source" in merge_sql
        assert "ON target.user_id = source.user_id" in merge_sql
        assert "WHEN MATCHED THEN UPDATE SET" in merge_sql
        assert "WHEN NOT MATCHED THEN INSERT" in merge_sql

        mock_conn.drop_table.assert_called_once_with(
            "__strata_staging_users", force=True
        )

    def test_write_merge_requires_keys(
        self, mock_ibis: mock.MagicMock
    ) -> None:
        """Verify merge mode raises ValueError without merge_keys."""
        backend = self._make_backend()
        data = pa.table({"user_id": [1], "score": [0.5]})
        mock_conn = mock.MagicMock()
        mock_ibis.databricks.connect.return_value = mock_conn

        with pytest.raises(ValueError, match="merge_keys required"):
            backend.write_table("users", data, mode="merge")

    def test_write_unsupported_mode(
        self, mock_ibis: mock.MagicMock
    ) -> None:
        """Verify unsupported write mode raises ValueError."""
        backend = self._make_backend()
        data = pa.table({"user_id": [1], "score": [0.5]})
        mock_conn = mock.MagicMock()
        mock_ibis.databricks.connect.return_value = mock_conn

        with pytest.raises(ValueError, match="Unsupported write mode"):
            backend.write_table("users", data, mode="invalid")


# ---------------------------------------------------------------------------
# Register source tests
# ---------------------------------------------------------------------------


class TestDatabricksRegisterSource:
    """Verify register_source creates correct views."""

    def test_register_databricks_source(self) -> None:
        """Verify register_source with DatabricksSourceConfig."""
        backend = databricks_mod.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="prod",
            schema_name="features",
        )
        config = databricks_source.DatabricksSourceConfig(
            catalog="raw_catalog",
            schema_name="raw",
            table="transactions",
        )
        mock_conn = mock.MagicMock()
        backend.register_source(mock_conn, "txns", config)

        mock_conn.raw_sql.assert_called_once_with(
            "CREATE OR REPLACE TEMPORARY VIEW txns "
            "AS SELECT * FROM raw_catalog.raw.transactions"
        )

    def test_register_source_missing_qualified_name(self) -> None:
        """Verify register_source raises for config without qualified_name."""
        backend = databricks_mod.DatabricksBackend.model_construct(
            kind="databricks",
            host="test.databricks.net",
            token="dapi_test",
            http_path="/sql/1.0/warehouses/abc",
            catalog="prod",
            schema_name="features",
        )
        config = mock.MagicMock(spec=[])  # No attributes at all
        mock_conn = mock.MagicMock()

        with pytest.raises(ValueError, match="qualified_name"):
            backend.register_source(mock_conn, "bad_source", config)


# ---------------------------------------------------------------------------
# Module-level exports
# ---------------------------------------------------------------------------


class TestDatabricksExports:
    """Verify module-level exports."""

    def test_init_exports_backend(self) -> None:
        """__init__ exports DatabricksBackend."""
        assert hasattr(databricks_mod, "DatabricksBackend")
        assert (
            databricks_mod.DatabricksBackend
            is databricks_backend.DatabricksBackend
        )

    def test_init_exports_source_config(self) -> None:
        """__init__ exports DatabricksSourceConfig."""
        assert hasattr(databricks_mod, "DatabricksSourceConfig")
        assert (
            databricks_mod.DatabricksSourceConfig
            is databricks_source.DatabricksSourceConfig
        )
