"""Consolidated infrastructure factory types.

Defines discriminated unions for all infrastructure components:
- BackendKind: offline compute+storage backends (DuckDB, MotherDuck, Databricks)
- RegistryKind: metadata registries (SQLite)
- OnlineStoreKind: online feature stores (SQLite)
- StorageKind: cloud storage configurations (S3, GCS)
"""

import strata.infra.backends.databricks as databricks
import strata.infra.backends.duckdb as duckdb
import strata.infra.backends.motherduck as motherduck
import strata.infra.backends.sqlite as sqlite
import strata.infra.serving.sqlite as sqlite_serving
import strata.infra.storage as storage_mod

RegistryKind = sqlite.SqliteRegistry
BackendKind = (
    duckdb.DuckDBBackend | motherduck.MotherDuckBackend | databricks.DatabricksBackend
)
OnlineStoreKind = sqlite_serving.SqliteOnlineStore
StorageKind = storage_mod.S3Storage | storage_mod.GCSStorage
