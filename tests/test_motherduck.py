"""Tests for the MotherDuck backend.

Validates config construction, path resolution, connection string format,
and API parity with BaseBackend. Does NOT connect to actual MotherDuck
(requires real token + cloud service).
"""

from __future__ import annotations

from unittest import mock

import pydantic as pdt
import pytest

import strata.infra.backends.motherduck as motherduck_mod


# ---------------------------------------------------------------------------
# Config validation tests
# ---------------------------------------------------------------------------


class TestMotherDuckConfig:
    """MotherDuckBackend config validation."""

    def test_config_basic(self) -> None:
        """Create with required fields, verify kind and attributes."""
        backend = motherduck_mod.MotherDuckBackend(
            token="md_test_token",
            database="my_db",
            path=".strata/data",
            catalog="features",
        )
        assert backend.kind == "motherduck"
        assert backend.token == "md_test_token"
        assert backend.database == "my_db"
        assert backend.path == ".strata/data"
        assert backend.catalog == "features"

    def test_config_default_format(self) -> None:
        """Default format is parquet."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        assert backend.format.kind == "parquet"

    def test_config_with_delta_format(self) -> None:
        """Format can be set to delta via dict."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok",
            database="db",
            path="p",
            catalog="c",
            format={"kind": "delta"},
        )
        assert backend.format.kind == "delta"

    def test_config_with_format_string_shorthand(self) -> None:
        """Format string shorthand 'delta' is coerced to dict."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok",
            database="db",
            path="p",
            catalog="c",
            format="delta",
        )
        assert backend.format.kind == "delta"

    def test_config_with_extensions(self) -> None:
        """Extensions list is accepted."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok",
            database="db",
            path="p",
            catalog="c",
            extensions=["httpfs", "spatial"],
        )
        assert backend.extensions == ["httpfs", "spatial"]

    def test_config_extensions_default_empty(self) -> None:
        """Extensions default to empty list."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        assert backend.extensions == []

    def test_config_frozen(self) -> None:
        """Model is frozen -- attributes cannot be mutated."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        with pytest.raises(pdt.ValidationError):
            backend.token = "new_token"

    def test_config_extra_forbid(self) -> None:
        """Extra fields are rejected."""
        with pytest.raises(pdt.ValidationError):
            motherduck_mod.MotherDuckBackend(
                token="tok",
                database="db",
                path="p",
                catalog="c",
                unknown_field="bad",
            )

    def test_config_missing_required_token(self) -> None:
        """Token is required."""
        with pytest.raises(pdt.ValidationError):
            motherduck_mod.MotherDuckBackend(
                database="db", path="p", catalog="c"
            )

    def test_config_missing_required_database(self) -> None:
        """Database is required."""
        with pytest.raises(pdt.ValidationError):
            motherduck_mod.MotherDuckBackend(
                token="tok", path="p", catalog="c"
            )

    def test_config_storage_default_none(self) -> None:
        """Storage defaults to None."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        assert backend.storage is None


# ---------------------------------------------------------------------------
# Table path resolution tests
# ---------------------------------------------------------------------------


class TestMotherDuckTablePath:
    """Table path resolution for local and cloud storage."""

    def test_table_path_local(self) -> None:
        """Without storage, returns local filesystem path."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok",
            database="db",
            path=".strata/data",
            catalog="features",
        )
        result = backend._table_path("users")
        assert result == ".strata/data/features/users"

    def test_table_path_with_storage(self) -> None:
        """With storage config, delegates to storage.table_uri()."""
        mock_storage = mock.MagicMock()
        mock_storage.table_uri.return_value = "s3://bucket/prefix/users"

        backend = motherduck_mod.MotherDuckBackend.model_construct(
            kind="motherduck",
            token="tok",
            database="db",
            path=".strata/data",
            catalog="features",
            format=None,
            extensions=[],
            storage=mock_storage,
        )
        result = backend._table_path("users")
        assert result == "s3://bucket/prefix/users"
        mock_storage.table_uri.assert_called_once_with("users")

    def test_storage_options_none_without_storage(self) -> None:
        """Without storage, _storage_options returns None."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        assert backend._storage_options() is None

    def test_storage_options_with_storage(self) -> None:
        """With storage, _storage_options delegates to storage."""
        mock_storage = mock.MagicMock()
        mock_storage.storage_options.return_value = {
            "AWS_REGION": "us-east-1"
        }

        backend = motherduck_mod.MotherDuckBackend.model_construct(
            kind="motherduck",
            token="tok",
            database="db",
            path="p",
            catalog="c",
            format=None,
            extensions=[],
            storage=mock_storage,
        )
        result = backend._storage_options()
        assert result == {"AWS_REGION": "us-east-1"}


# ---------------------------------------------------------------------------
# Connection string tests
# ---------------------------------------------------------------------------


def _mock_ibis() -> tuple[mock.MagicMock, mock.MagicMock]:
    """Create mock ibis module with duckdb.connect for deferred import.

    Returns:
        Tuple of (mock_ibis_module, mock_connect_fn).
    """
    mock_connect = mock.MagicMock()
    mock_duckdb = mock.MagicMock()
    mock_duckdb.connect = mock_connect
    mock_ibis = mock.MagicMock()
    mock_ibis.duckdb = mock_duckdb
    return mock_ibis, mock_connect


class TestMotherDuckConnection:
    """Connection string and method behavior."""

    def test_connection_uses_md_protocol(self) -> None:
        """connect() uses md:{database}?motherduck_token={token} format."""
        import sys

        backend = motherduck_mod.MotherDuckBackend(
            token="my_secret_token",
            database="analytics_db",
            path="p",
            catalog="c",
        )

        mock_ibis, mock_connect = _mock_ibis()
        mock_conn = mock.MagicMock()
        mock_connect.return_value = mock_conn

        with mock.patch.dict(sys.modules, {"ibis": mock_ibis, "ibis.duckdb": mock_ibis.duckdb}):
            result = backend.connect()

            mock_connect.assert_called_once_with(
                database="md:analytics_db?motherduck_token=my_secret_token"
            )
            assert result is mock_conn

    def test_connection_installs_extensions(self) -> None:
        """connect() installs and loads requested extensions."""
        import sys

        backend = motherduck_mod.MotherDuckBackend(
            token="tok",
            database="db",
            path="p",
            catalog="c",
            extensions=["httpfs", "spatial"],
        )

        mock_ibis, mock_connect = _mock_ibis()
        mock_conn = mock.MagicMock()
        mock_connect.return_value = mock_conn

        with mock.patch.dict(sys.modules, {"ibis": mock_ibis, "ibis.duckdb": mock_ibis.duckdb}):
            backend.connect()

            calls = mock_conn.raw_sql.call_args_list
            assert mock.call("INSTALL httpfs") in calls
            assert mock.call("LOAD httpfs") in calls
            assert mock.call("INSTALL spatial") in calls
            assert mock.call("LOAD spatial") in calls

    def test_connection_no_extensions(self) -> None:
        """connect() with no extensions does not call raw_sql."""
        import sys

        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )

        mock_ibis, mock_connect = _mock_ibis()
        mock_conn = mock.MagicMock()
        mock_connect.return_value = mock_conn

        with mock.patch.dict(sys.modules, {"ibis": mock_ibis, "ibis.duckdb": mock_ibis.duckdb}):
            backend.connect()

            mock_conn.raw_sql.assert_not_called()


# ---------------------------------------------------------------------------
# BaseBackend parity tests
# ---------------------------------------------------------------------------


class TestMotherDuckParity:
    """Verify MotherDuckBackend implements all BaseBackend methods."""

    def test_has_all_backend_methods(self) -> None:
        """MotherDuckBackend implements all BaseBackend abstract methods."""
        import strata.infra.backends.base as base

        backend_methods = [
            "connect",
            "register_source",
            "execute",
            "write_table",
            "read_table",
            "drop_table",
            "delete_range",
            "table_exists",
        ]
        for method_name in backend_methods:
            assert hasattr(motherduck_mod.MotherDuckBackend, method_name), (
                f"Missing method: {method_name}"
            )
            # Verify the method is actually overridden (not just inherited)
            md_method = getattr(motherduck_mod.MotherDuckBackend, method_name)
            base_method = getattr(base.BaseBackend, method_name)
            assert md_method is not base_method, (
                f"Method {method_name} not overridden"
            )

    def test_inherits_base_backend(self) -> None:
        """MotherDuckBackend inherits from BaseBackend."""
        import strata.infra.backends.base as base

        assert issubclass(
            motherduck_mod.MotherDuckBackend, base.BaseBackend
        )

    def test_has_kind_discriminator(self) -> None:
        """MotherDuckBackend has kind='motherduck' discriminator."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        assert backend.kind == "motherduck"

    def test_execute_delegates_to_ibis(self) -> None:
        """execute() calls conn.to_pyarrow(expr)."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        mock_conn = mock.MagicMock()
        mock_expr = mock.MagicMock()
        mock_table = mock.MagicMock()
        mock_conn.to_pyarrow.return_value = mock_table

        result = backend.execute(mock_conn, mock_expr)

        mock_conn.to_pyarrow.assert_called_once_with(mock_expr)
        assert result is mock_table

    def test_register_source_parquet(self) -> None:
        """register_source reads parquet files."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        mock_conn = mock.MagicMock()
        mock_config = mock.MagicMock()
        mock_config.path = "/data/source.parquet"
        mock_config.format = "parquet"

        backend.register_source(mock_conn, "my_source", mock_config)

        mock_conn.read_parquet.assert_called_once_with(
            "/data/source.parquet", table_name="my_source"
        )

    def test_register_source_csv(self) -> None:
        """register_source reads csv files."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        mock_conn = mock.MagicMock()
        mock_config = mock.MagicMock()
        mock_config.path = "/data/source.csv"
        mock_config.format = "csv"

        backend.register_source(mock_conn, "my_source", mock_config)

        mock_conn.read_csv.assert_called_once_with(
            "/data/source.csv", table_name="my_source"
        )

    def test_register_source_missing_path(self) -> None:
        """register_source raises ValueError for missing path."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        mock_conn = mock.MagicMock()
        mock_config = mock.MagicMock(spec=[])  # No path attribute

        with pytest.raises(ValueError, match="missing a 'path' attribute"):
            backend.register_source(mock_conn, "my_source", mock_config)

    def test_register_source_unsupported_format(self) -> None:
        """register_source raises ValueError for unsupported format."""
        backend = motherduck_mod.MotherDuckBackend(
            token="tok", database="db", path="p", catalog="c"
        )
        mock_conn = mock.MagicMock()
        mock_config = mock.MagicMock()
        mock_config.path = "/data/source.avro"
        mock_config.format = "avro"

        with pytest.raises(ValueError, match="Unsupported source format"):
            backend.register_source(mock_conn, "my_source", mock_config)


# ---------------------------------------------------------------------------
# Local table_exists and drop_table tests
# ---------------------------------------------------------------------------


class TestMotherDuckLocalOps:
    """Local filesystem operations (no cloud storage)."""

    def test_table_exists_local(self, tmp_path: object) -> None:
        """table_exists returns True when local path exists."""
        import pathlib

        tmp = pathlib.Path(str(tmp_path))
        data_dir = tmp / "data" / "features" / "users"
        data_dir.mkdir(parents=True)

        backend = motherduck_mod.MotherDuckBackend(
            token="tok",
            database="db",
            path=str(tmp / "data"),
            catalog="features",
        )
        assert backend.table_exists("users") is True
        assert backend.table_exists("nonexistent") is False

    def test_drop_table_local_dir(self, tmp_path: object) -> None:
        """drop_table removes local directory."""
        import pathlib

        tmp = pathlib.Path(str(tmp_path))
        data_dir = tmp / "data" / "features" / "users"
        data_dir.mkdir(parents=True)

        backend = motherduck_mod.MotherDuckBackend(
            token="tok",
            database="db",
            path=str(tmp / "data"),
            catalog="features",
        )
        assert data_dir.exists()
        backend.drop_table("users")
        assert not data_dir.exists()

    def test_drop_table_local_file(self, tmp_path: object) -> None:
        """drop_table removes local file."""
        import pathlib

        tmp = pathlib.Path(str(tmp_path))
        (tmp / "data" / "features").mkdir(parents=True)
        file_path = tmp / "data" / "features" / "users"
        file_path.write_text("test")

        backend = motherduck_mod.MotherDuckBackend(
            token="tok",
            database="db",
            path=str(tmp / "data"),
            catalog="features",
        )
        assert file_path.exists()
        backend.drop_table("users")
        assert not file_path.exists()

    def test_drop_table_nonexistent_no_error(self, tmp_path: object) -> None:
        """drop_table for nonexistent table does not raise."""
        import pathlib

        tmp = pathlib.Path(str(tmp_path))
        (tmp / "data" / "features").mkdir(parents=True)

        backend = motherduck_mod.MotherDuckBackend(
            token="tok",
            database="db",
            path=str(tmp / "data"),
            catalog="features",
        )
        # Should not raise
        backend.drop_table("nonexistent")
