"""Tests for cloud storage configuration models and integration.

Tests cover:
- S3Storage URI generation and storage_options
- GCSStorage URI generation and storage_options
- DuckDBBackend cloud path resolution with storage
- EnvironmentSettings storage field parsing
"""

from __future__ import annotations

import strata.infra.storage as storage
import strata.infra.backends.duckdb.backend as ddb_backend
import strata.settings as settings_mod


# ---------------------------------------------------------------------------
# S3Storage tests
# ---------------------------------------------------------------------------


class TestS3Storage:
    """Tests for S3Storage config model."""

    def test_s3_table_uri_basic(self) -> None:
        """S3Storage with bucket and prefix produces correct URI."""
        s3 = storage.S3Storage(bucket="my-bucket", prefix="features")
        assert s3.table_uri("users") == "s3://my-bucket/features/users"

    def test_s3_table_uri_no_prefix(self) -> None:
        """S3Storage without prefix omits the prefix segment."""
        s3 = storage.S3Storage(bucket="my-bucket")
        assert s3.table_uri("users") == "s3://my-bucket/users"

    def test_s3_table_uri_trailing_slash_prefix(self) -> None:
        """Trailing slash in prefix does not produce double slashes."""
        s3 = storage.S3Storage(bucket="my-bucket", prefix="features/")
        assert s3.table_uri("users") == "s3://my-bucket/features/users"

    def test_s3_table_uri_leading_slash_prefix(self) -> None:
        """Leading slash in prefix does not produce double slashes."""
        s3 = storage.S3Storage(bucket="my-bucket", prefix="/features")
        assert s3.table_uri("users") == "s3://my-bucket/features/users"

    def test_s3_table_uri_both_slashes_prefix(self) -> None:
        """Both leading and trailing slashes stripped from prefix."""
        s3 = storage.S3Storage(bucket="my-bucket", prefix="/features/")
        assert s3.table_uri("users") == "s3://my-bucket/features/users"

    def test_s3_storage_options_ambient(self) -> None:
        """No explicit creds returns empty dict (ambient credentials)."""
        s3 = storage.S3Storage(bucket="my-bucket")
        assert s3.storage_options() == {}

    def test_s3_storage_options_explicit(self) -> None:
        """Explicit access_key_id and secret_access_key included in options."""
        s3 = storage.S3Storage(
            bucket="my-bucket",
            access_key_id="AKIA123",
            secret_access_key="secret456",
        )
        opts = s3.storage_options()
        assert opts["AWS_ACCESS_KEY_ID"] == "AKIA123"
        assert opts["AWS_SECRET_ACCESS_KEY"] == "secret456"

    def test_s3_storage_options_region(self) -> None:
        """Region is included in storage_options when set."""
        s3 = storage.S3Storage(bucket="my-bucket", region="us-west-2")
        opts = s3.storage_options()
        assert opts["AWS_REGION"] == "us-west-2"
        assert "AWS_ACCESS_KEY_ID" not in opts

    def test_s3_storage_options_all_fields(self) -> None:
        """All credential fields appear in options when set."""
        s3 = storage.S3Storage(
            bucket="my-bucket",
            region="eu-west-1",
            access_key_id="AKIA789",
            secret_access_key="secret",
        )
        opts = s3.storage_options()
        assert len(opts) == 3
        assert opts["AWS_REGION"] == "eu-west-1"
        assert opts["AWS_ACCESS_KEY_ID"] == "AKIA789"
        assert opts["AWS_SECRET_ACCESS_KEY"] == "secret"

    def test_s3_frozen_model(self) -> None:
        """S3Storage is a frozen Pydantic model."""
        s3 = storage.S3Storage(bucket="test")
        try:
            s3.bucket = "other"  # type: ignore[misc]
            raise AssertionError("Should have raised")
        except Exception:
            pass  # Expected: frozen model

    def test_s3_kind_field(self) -> None:
        """S3Storage has kind='s3' discriminator."""
        s3 = storage.S3Storage(bucket="test")
        assert s3.kind == "s3"


# ---------------------------------------------------------------------------
# GCSStorage tests
# ---------------------------------------------------------------------------


class TestGCSStorage:
    """Tests for GCSStorage config model."""

    def test_gcs_table_uri_basic(self) -> None:
        """GCSStorage with bucket and prefix produces correct URI."""
        gcs = storage.GCSStorage(bucket="my-bucket", prefix="features")
        assert gcs.table_uri("users") == "gs://my-bucket/features/users"

    def test_gcs_table_uri_no_prefix(self) -> None:
        """GCSStorage without prefix omits the prefix segment."""
        gcs = storage.GCSStorage(bucket="my-bucket")
        assert gcs.table_uri("users") == "gs://my-bucket/users"

    def test_gcs_table_uri_trailing_slash(self) -> None:
        """Trailing slash in prefix does not produce double slashes."""
        gcs = storage.GCSStorage(bucket="my-bucket", prefix="features/")
        assert gcs.table_uri("users") == "gs://my-bucket/features/users"

    def test_gcs_storage_options_ambient(self) -> None:
        """No creds returns empty dict (Application Default Credentials)."""
        gcs = storage.GCSStorage(bucket="my-bucket")
        assert gcs.storage_options() == {}

    def test_gcs_storage_options_explicit(self) -> None:
        """Service account key path included in options when set."""
        gcs = storage.GCSStorage(
            bucket="my-bucket",
            service_account_key="/path/to/key.json",
        )
        opts = gcs.storage_options()
        assert opts["GOOGLE_SERVICE_ACCOUNT_KEY"] == "/path/to/key.json"

    def test_gcs_frozen_model(self) -> None:
        """GCSStorage is a frozen Pydantic model."""
        gcs = storage.GCSStorage(bucket="test")
        try:
            gcs.bucket = "other"  # type: ignore[misc]
            raise AssertionError("Should have raised")
        except Exception:
            pass  # Expected: frozen model

    def test_gcs_kind_field(self) -> None:
        """GCSStorage has kind='gcs' discriminator."""
        gcs = storage.GCSStorage(bucket="test")
        assert gcs.kind == "gcs"


# ---------------------------------------------------------------------------
# DuckDBBackend integration tests
# ---------------------------------------------------------------------------


class TestDuckDBBackendStorage:
    """Tests for DuckDBBackend cloud path resolution with storage."""

    def test_duckdb_table_path_local(self) -> None:
        """DuckDBBackend with no storage returns local path."""
        backend = ddb_backend.DuckDBBackend.model_construct(
            kind="duckdb",
            path=".strata/data",
            catalog="features",
            storage=None,
        )
        path = backend._table_path("users")
        assert path == ".strata/data/features/users"

    def test_duckdb_table_path_with_s3_storage(self) -> None:
        """DuckDBBackend with S3 storage returns S3 URI."""
        s3 = storage.S3Storage(bucket="my-bucket", prefix="features")
        backend = ddb_backend.DuckDBBackend.model_construct(
            kind="duckdb",
            path=".strata/data",
            catalog="cat",
            storage=s3,
        )
        assert backend._table_path("users") == "s3://my-bucket/features/users"

    def test_duckdb_table_path_with_gcs_storage(self) -> None:
        """DuckDBBackend with GCS storage returns GCS URI."""
        gcs = storage.GCSStorage(bucket="my-bucket", prefix="data")
        backend = ddb_backend.DuckDBBackend.model_construct(
            kind="duckdb",
            path=".strata/data",
            catalog="cat",
            storage=gcs,
        )
        assert backend._table_path("users") == "gs://my-bucket/data/users"

    def test_duckdb_storage_options_none_for_local(self) -> None:
        """DuckDBBackend with no storage returns None storage_options."""
        backend = ddb_backend.DuckDBBackend.model_construct(
            kind="duckdb",
            path=".strata/data",
            catalog="features",
            storage=None,
        )
        assert backend._storage_options() is None

    def test_duckdb_storage_options_from_s3(self) -> None:
        """DuckDBBackend with S3 storage returns S3 credentials."""
        s3 = storage.S3Storage(
            bucket="test", region="us-east-1", access_key_id="AKIA"
        )
        backend = ddb_backend.DuckDBBackend.model_construct(
            kind="duckdb",
            path=".strata/data",
            catalog="features",
            storage=s3,
        )
        opts = backend._storage_options()
        assert opts is not None
        assert opts["AWS_REGION"] == "us-east-1"
        assert opts["AWS_ACCESS_KEY_ID"] == "AKIA"

    def test_duckdb_storage_options_none_for_ambient_s3(self) -> None:
        """DuckDBBackend with S3 but no explicit creds returns None."""
        s3 = storage.S3Storage(bucket="test")
        backend = ddb_backend.DuckDBBackend.model_construct(
            kind="duckdb",
            path=".strata/data",
            catalog="features",
            storage=s3,
        )
        # storage_options() returns {} which is falsy, so _storage_options returns None
        assert backend._storage_options() is None

    def test_duckdb_drop_table_skips_for_cloud(self, tmp_path) -> None:
        """DuckDBBackend.drop_table is a no-op when storage is set."""
        s3 = storage.S3Storage(bucket="test", prefix="features")
        backend = ddb_backend.DuckDBBackend.model_construct(
            kind="duckdb",
            path=str(tmp_path),
            catalog="features",
            storage=s3,
            format=None,
        )
        # Should not raise, even though no local file exists
        backend.drop_table("nonexistent")


# ---------------------------------------------------------------------------
# Settings integration tests
# ---------------------------------------------------------------------------


class TestSettingsStorage:
    """Tests for EnvironmentSettings with storage field."""

    def test_environment_settings_without_storage(self) -> None:
        """Existing configs without storage still work (backward compat)."""
        env = settings_mod.EnvironmentSettings.model_validate(
            {
                "registry": {"kind": "sqlite", "path": "/tmp/test.db"},
                "backend": {
                    "kind": "duckdb",
                    "path": "/tmp/data",
                    "catalog": "features",
                },
            }
        )
        assert env.storage is None

    def test_environment_settings_with_s3_storage(self) -> None:
        """EnvironmentSettings accepts S3 storage config."""
        env = settings_mod.EnvironmentSettings.model_validate(
            {
                "registry": {"kind": "sqlite", "path": "/tmp/test.db"},
                "backend": {
                    "kind": "duckdb",
                    "path": "/tmp/data",
                    "catalog": "features",
                },
                "storage": {
                    "kind": "s3",
                    "bucket": "my-bucket",
                    "prefix": "features",
                    "region": "us-east-1",
                },
            }
        )
        assert env.storage is not None
        assert env.storage.kind == "s3"
        assert env.storage.bucket == "my-bucket"
        assert env.storage.table_uri("users") == "s3://my-bucket/features/users"

    def test_environment_settings_with_gcs_storage(self) -> None:
        """EnvironmentSettings accepts GCS storage config."""
        env = settings_mod.EnvironmentSettings.model_validate(
            {
                "registry": {"kind": "sqlite", "path": "/tmp/test.db"},
                "backend": {
                    "kind": "duckdb",
                    "path": "/tmp/data",
                    "catalog": "features",
                },
                "storage": {
                    "kind": "gcs",
                    "bucket": "my-bucket",
                    "prefix": "data",
                },
            }
        )
        assert env.storage is not None
        assert env.storage.kind == "gcs"
        assert env.storage.table_uri("users") == "gs://my-bucket/data/users"

    def test_strata_yaml_with_storage(self, tmp_path) -> None:
        """Load a strata.yaml that includes storage section."""
        config_path = tmp_path / "strata.yaml"
        config_path.write_text(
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
"""
        )
        s = settings_mod.load_strata_settings(path=config_path)
        env = s.active_environment
        assert env.storage is not None
        assert env.storage.kind == "s3"
        assert env.storage.bucket == "my-bucket"
        assert (
            env.storage.table_uri("users")
            == "s3://my-bucket/features/dev/users"
        )

    def test_strata_yaml_without_storage(self, tmp_path) -> None:
        """Load a strata.yaml without storage (backward compat)."""
        config_path = tmp_path / "strata.yaml"
        config_path.write_text(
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
"""
        )
        s = settings_mod.load_strata_settings(path=config_path)
        env = s.active_environment
        assert env.storage is None
