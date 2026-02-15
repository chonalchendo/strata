"""MotherDuck backend -- cloud-hosted DuckDB with token authentication.

MotherDuck IS DuckDB in the cloud. All existing DuckDB operations work
with minimal changes. The backend connects via the ``md:`` protocol,
authenticates with a token, and provides full parity with DuckDBBackend
for build, compile, quality, freshness, and publish.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Literal, override

import pyarrow as pa
import pydantic as pdt

import strata.formats as formats
import strata.infra.backends.base as base

if TYPE_CHECKING:
    import ibis


class MotherDuckBackend(base.BaseBackend):
    """MotherDuck backend for team collaboration via cloud-hosted DuckDB.

    Connects to MotherDuck via the ``md:`` protocol with token
    authentication. Delegates output I/O to its format instance
    (Parquet or Delta), same as DuckDBBackend.

    Configuration example::

        MotherDuckBackend(
            token="${MOTHERDUCK_TOKEN}",
            database="my_db",
            path=".strata/data",
            catalog="features",
        )
    """

    kind: Literal["motherduck"] = "motherduck"
    token: str
    database: str
    path: str
    catalog: str
    format: Annotated[formats.FormatKind, pdt.Field(discriminator="kind")] = (
        formats.ParquetFormat()
    )
    extensions: list[str] = pdt.Field(default_factory=list)
    storage: Any = None

    def _table_path(self, table_name: str) -> str:
        """Resolve the path for a named table.

        When a storage config is set, delegates to ``storage.table_uri()``
        to produce a cloud URI (e.g. ``s3://bucket/prefix/table``).
        Otherwise returns a local filesystem path string.

        Returns:
            Path string -- local or cloud URI.
        """
        if self.storage is not None:
            return self.storage.table_uri(table_name)
        return str(Path(self.path) / self.catalog / table_name)

    def _storage_options(self) -> dict[str, str] | None:
        """Get storage options from the storage config, if present.

        Returns:
            Dict of storage options for delta-rs, or None.
        """
        if self.storage is not None:
            return self.storage.storage_options()
        return None

    @override
    def connect(self) -> ibis.BaseBackend:
        """Create an Ibis DuckDB connection to MotherDuck.

        Connects via the ``md:`` protocol with the token passed in the
        connection string to avoid global state pollution.

        Installs and loads any requested extensions after connecting.
        """
        import ibis

        conn = ibis.duckdb.connect(
            database=f"md:{self.database}?motherduck_token={self.token}"
        )

        for ext in self.extensions:
            conn.raw_sql(f"INSTALL {ext}")
            conn.raw_sql(f"LOAD {ext}")

        return conn

    @override
    def register_source(
        self,
        conn: ibis.BaseBackend,
        name: str,
        config: base.BaseSourceConfig,
    ) -> None:
        """Register an external data source with the Ibis connection.

        Same as DuckDBBackend -- reads source file format and registers
        it as a named table in the DuckDB connection.

        Args:
            conn: Active Ibis DuckDB connection.
            name: Table name to register as.
            config: Source configuration with path and format info.
        """
        source_path = getattr(config, "path", None)
        source_format = getattr(config, "format", "parquet")

        if source_path is None:
            msg = f"Source config for '{name}' is missing a 'path' attribute."
            raise ValueError(msg)

        if source_format == "parquet":
            conn.read_parquet(source_path, table_name=name)
        elif source_format == "csv":
            conn.read_csv(source_path, table_name=name)
        elif source_format == "json":
            conn.raw_sql(
                f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM read_json_auto('{source_path}')"
            )
        elif source_format == "delta":
            conn.raw_sql(
                f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM delta_scan('{source_path}')"
            )
        else:
            msg = f"Unsupported source format: {source_format}"
            raise ValueError(msg)

    @override
    def execute(self, conn: ibis.BaseBackend, expr: ibis.Expr) -> pa.Table:
        """Execute an Ibis expression via the MotherDuck connection.

        Args:
            conn: Active Ibis DuckDB connection (MotherDuck).
            expr: Ibis expression tree (from the compiler).

        Returns:
            PyArrow Table with query results.
        """
        return conn.to_pyarrow(expr)

    @override
    def write_table(
        self,
        table_name: str,
        data: pa.Table,
        mode: str = "append",
        merge_keys: list[str] | None = None,
    ) -> None:
        """Write data to a table, delegating I/O to the format.

        Passes storage_options through to the format when a storage
        config is set, enabling cloud writes (S3, GCS).

        Args:
            table_name: Logical table name.
            data: PyArrow Table to write.
            mode: Write mode -- "append" or "merge".
            merge_keys: Keys for merge upsert.
        """
        table_path = self._table_path(table_name)
        storage_options = self._storage_options()
        self.format.write(
            path=table_path,
            data=data,
            mode=mode,
            merge_keys=merge_keys,
            **({"storage_options": storage_options} if storage_options else {}),
        )

    @override
    def read_table(
        self,
        table_name: str,
        version: int | None = None,
    ) -> pa.Table:
        """Read data from a table, delegating I/O to the format.

        Passes storage_options through to the format when a storage
        config is set, enabling cloud reads (S3, GCS).

        Args:
            table_name: Logical table name.
            version: Optional version for time-travel reads.

        Returns:
            PyArrow Table with the data.
        """
        table_path = self._table_path(table_name)
        storage_options = self._storage_options()
        return self.format.read(
            path=table_path,
            version=version,
            **({"storage_options": storage_options} if storage_options else {}),
        )

    @override
    def drop_table(self, table_name: str) -> None:
        """Remove a table and all its data.

        When storage is set (cloud), delegates to delta-rs for cloud
        deletion. When local, uses filesystem deletion.

        Args:
            table_name: Logical table name to drop.
        """
        if self.storage is not None:
            # Cloud storage: attempt delta-rs deletion
            import deltalake as dl

            table_path = self._table_path(table_name)
            storage_options = self._storage_options()
            if dl.DeltaTable.is_deltatable(
                table_path, storage_options=storage_options
            ):
                dt = dl.DeltaTable(
                    table_path, storage_options=storage_options
                )
                dt.delete()
        else:
            local_path = Path(self.path) / self.catalog / table_name
            if local_path.is_dir():
                shutil.rmtree(local_path)
            elif local_path.is_file():
                local_path.unlink()

    @override
    def delete_range(
        self,
        table_name: str,
        partition_col: str,
        start: str,
        end: str,
    ) -> None:
        """Delete data within a partition range via format delegation.

        Passes storage_options through when a storage config is set.

        Args:
            table_name: Logical table name.
            partition_col: Column to filter on.
            start: Range start (inclusive).
            end: Range end (exclusive).
        """
        table_path = self._table_path(table_name)
        storage_options = self._storage_options()
        self.format.delete_range(
            path=table_path,
            partition_col=partition_col,
            start=start,
            end=end,
            **({"storage_options": storage_options} if storage_options else {}),
        )

    @override
    def table_exists(self, table_name: str) -> bool:
        """Check if a table exists.

        When storage is set (cloud), attempts to open a DeltaTable.
        When local, checks filesystem path existence.

        Args:
            table_name: Logical table name.

        Returns:
            True if table exists.
        """
        if self.storage is not None:
            import deltalake as dl

            table_path = self._table_path(table_name)
            storage_options = self._storage_options()
            try:
                dl.DeltaTable(table_path, storage_options=storage_options)
            except Exception:  # noqa: BLE001
                return False
            else:
                return True
        return Path(self._table_path(table_name)).exists()
