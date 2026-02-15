"""Tests for infrastructure factory type unions and discriminators."""

from __future__ import annotations

import pydantic as pdt
import pytest

import strata.infra as infra
import strata.infra.backends.databricks as databricks_mod
import strata.infra.backends.duckdb as duckdb_mod
import strata.infra.backends.motherduck as motherduck_mod
import strata.infra.storage as storage_mod


# --- BackendKind discriminator tests ---


class TestBackendKindDiscriminator:
    """Verify BackendKind union routes to correct class via kind field."""

    def test_backend_kind_duckdb(self, tmp_path):
        """DuckDB backend resolves via kind='duckdb'."""
        adapter = pdt.TypeAdapter(infra.BackendKind)
        backend = adapter.validate_python(
            {
                "kind": "duckdb",
                "path": str(tmp_path / "data"),
                "catalog": "features",
            }
        )
        assert isinstance(backend, duckdb_mod.DuckDBBackend)
        assert backend.kind == "duckdb"

    def test_backend_kind_motherduck(self, tmp_path):
        """MotherDuck backend resolves via kind='motherduck'."""
        adapter = pdt.TypeAdapter(infra.BackendKind)
        backend = adapter.validate_python(
            {
                "kind": "motherduck",
                "token": "test_token",
                "database": "mydb",
                "path": str(tmp_path / "data"),
                "catalog": "features",
            }
        )
        assert isinstance(backend, motherduck_mod.MotherDuckBackend)
        assert backend.kind == "motherduck"
        assert backend.token == "test_token"

    def test_backend_kind_databricks(self):
        """Databricks backend resolves via kind='databricks'."""
        adapter = pdt.TypeAdapter(infra.BackendKind)
        backend = adapter.validate_python(
            {
                "kind": "databricks",
                "host": "test.databricks.net",
                "token": "dapi_test",
                "http_path": "/sql/1.0/warehouses/abc",
                "catalog": "prod",
            }
        )
        assert isinstance(backend, databricks_mod.DatabricksBackend)
        assert backend.kind == "databricks"
        assert backend.catalog == "prod"

    def test_backend_kind_invalid(self):
        """Invalid kind raises validation error."""
        adapter = pdt.TypeAdapter(infra.BackendKind)
        with pytest.raises(pdt.ValidationError):
            adapter.validate_python({"kind": "postgres", "path": "/tmp"})


# --- StorageKind discriminator tests ---


class TestStorageKindDiscriminator:
    """Verify StorageKind union routes correctly."""

    def test_storage_kind_s3(self):
        """S3 storage resolves via kind='s3'."""
        adapter = pdt.TypeAdapter(infra.StorageKind)
        storage = adapter.validate_python(
            {"kind": "s3", "bucket": "my-bucket", "prefix": "features"}
        )
        assert isinstance(storage, storage_mod.S3Storage)
        assert storage.bucket == "my-bucket"

    def test_storage_kind_gcs(self):
        """GCS storage resolves via kind='gcs'."""
        adapter = pdt.TypeAdapter(infra.StorageKind)
        storage = adapter.validate_python(
            {"kind": "gcs", "bucket": "my-bucket"}
        )
        assert isinstance(storage, storage_mod.GCSStorage)
        assert storage.bucket == "my-bucket"


# --- Union completeness ---


class TestUnionCompleteness:
    """Ensure all expected types are in the unions."""

    def test_backend_union_has_three_members(self):
        """BackendKind includes DuckDB, MotherDuck, and Databricks."""
        # Check the union type args
        args = infra.BackendKind.__args__
        type_names = {t.__name__ for t in args}
        assert type_names == {
            "DuckDBBackend",
            "MotherDuckBackend",
            "DatabricksBackend",
        }

    def test_storage_union_has_two_members(self):
        """StorageKind includes S3 and GCS."""
        args = infra.StorageKind.__args__
        type_names = {t.__name__ for t in args}
        assert type_names == {"S3Storage", "GCSStorage"}
