"""Consolidated infrastructure factory types.

Defines discriminated unions for all infrastructure components:
- BackendKind: offline compute+storage backends (DuckDB, etc.)
- RegistryKind: metadata registries (SQLite, etc.)
- OnlineStoreKind: online feature stores (SQLite, etc.)
- StorageKind: cloud storage configurations (S3, GCS, etc.)
"""

import strata.infra.backends.duckdb as duckdb
import strata.infra.backends.sqlite as sqlite
import strata.infra.serving.sqlite as sqlite_serving
import strata.infra.storage as storage_mod

RegistryKind = sqlite.SqliteRegistry
BackendKind = duckdb.DuckDBBackend
OnlineStoreKind = sqlite_serving.SqliteOnlineStore
StorageKind = storage_mod.S3Storage | storage_mod.GCSStorage
