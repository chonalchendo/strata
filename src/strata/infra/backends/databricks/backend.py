"""Databricks backend -- connects to SQL Warehouse via Ibis Databricks backend.

Uses Unity Catalog for table addressing and Databricks-managed Delta storage.
Databricks owns both compute and storage -- no separate format delegation needed.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, override

import pyarrow as pa
import pydantic as pdt

import strata.formats as formats
import strata.infra.backends.base as base
import strata.infra.backends.databricks.source as databricks_source

if TYPE_CHECKING:
    import ibis


class DatabricksBackend(base.BaseBackend):
    """Databricks backend for production workloads via SQL Warehouse.

    Connects to a Databricks SQL Warehouse using the Ibis Databricks
    backend (which wraps databricks-sql-connector). All table addressing
    uses fully-qualified Unity Catalog paths (catalog.schema.table).

    Databricks manages both compute and storage internally. The ``format``
    field is kept for BaseBackend compatibility but is not used for I/O --
    all reads and writes go through the Ibis connection directly.

    Configuration example::

        import strata.infra.backends.databricks as databricks_mod

        backend = databricks_mod.DatabricksBackend(
            host="adb-123456789.azuredatabricks.net",
            token="${DATABRICKS_TOKEN}",
            http_path="/sql/1.0/warehouses/abc123",
            catalog="production",
            schema_name="features",
        )

    Note:
        Requires the ``databricks-sql-connector`` package. The import
        will fail gracefully if not installed -- the backend is only
        instantiated when ``kind: databricks`` appears in strata.yaml.
    """

    kind: Literal["databricks"] = "databricks"
    host: str = pdt.Field(
        description="Databricks workspace URL (e.g. adb-xxx.azuredatabricks.net)"
    )
    token: str = pdt.Field(
        description="Personal access token (from ${DATABRICKS_TOKEN})"
    )
    http_path: str = pdt.Field(
        description="SQL Warehouse HTTP path (e.g. /sql/1.0/warehouses/xxx)"
    )
    catalog: str = pdt.Field(description="Unity Catalog catalog name")
    schema_name: str = pdt.Field(
        default="default", description="Unity Catalog schema name"
    )
    env: str = pdt.Field(
        default="",
        description="Environment suffix for source catalog resolution",
    )
    format: formats.FormatKind = formats.DeltaFormat()

    def _qualified_name(self, table_name: str) -> str:
        """Return the fully-qualified Unity Catalog table path.

        Args:
            table_name: Logical table name.

        Returns:
            String like ``catalog.schema.table_name``.
        """
        return f"{self.catalog}.{self.schema_name}.{table_name}"

    @override
    def connect(self) -> "ibis.BaseBackend":
        """Create an Ibis Databricks connection via SQL Warehouse.

        Uses deferred import of ``ibis`` to avoid loading the heavy
        module at config parse time.

        Returns:
            Connected Ibis Databricks backend instance.
        """
        import ibis

        return ibis.databricks.connect(
            server_hostname=self.host,
            http_path=self.http_path,
            access_token=self.token,
            catalog=self.catalog,
            database=self.schema_name,
        )

    @override
    def register_source(
        self,
        conn: "ibis.BaseBackend",
        name: str,
        config: base.BaseSourceConfig,
    ) -> None:
        """Register a Unity Catalog table as a named source.

        For ``DatabricksSourceConfig``, creates a temporary view pointing
        to the fully-qualified Unity Catalog table. For other source configs,
        falls back to registering by qualified name attribute.

        Args:
            conn: Active Ibis Databricks connection.
            name: Table name to register as.
            config: Source configuration with Unity Catalog coordinates.
        """
        if isinstance(config, databricks_source.DatabricksSourceConfig):
            source_env = config.env or self.env
            if source_env:
                catalog = f"{config.catalog}_{source_env}"
            else:
                catalog = config.catalog
            qualified = f"{catalog}.{config.schema_name}.{config.table}"
        else:
            qualified = getattr(config, "qualified_name", None)
            if qualified is None:
                msg = (
                    f"Source config for '{name}' must have a "
                    "'qualified_name' attribute for Databricks backend."
                )
                raise ValueError(msg)

        conn.raw_sql(
            f"CREATE OR REPLACE TEMPORARY VIEW {name} "
            f"AS SELECT * FROM {qualified}"
        )

    @override
    def execute(self, conn: "ibis.BaseBackend", expr: "ibis.Expr") -> pa.Table:
        """Execute an Ibis expression via the Databricks SQL Warehouse.

        Args:
            conn: Active Ibis Databricks connection.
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
        """Write data to a Unity Catalog managed Delta table.

        For mode="overwrite": uses ``conn.create_table`` with overwrite.
        For mode="append": registers data as temp table, then INSERT INTO.
        For mode="merge": constructs a MERGE SQL statement using merge_keys.

        Args:
            table_name: Logical table name.
            data: PyArrow Table to write.
            mode: Write mode -- "overwrite", "append", or "merge".
            merge_keys: Keys for merge upsert (required when mode="merge").
        """
        import ibis

        conn = ibis.databricks.connect(
            server_hostname=self.host,
            http_path=self.http_path,
            access_token=self.token,
            catalog=self.catalog,
            database=self.schema_name,
        )
        qualified = self._qualified_name(table_name)

        # Ibis Databricks backend: conn.create_table() ignores the
        # ``database`` param and writes to ``default`` schema.  We use it
        # only for staging data, then move to the correct location with
        # qualified SQL (catalog.schema.table).  Temp tables are not
        # supported, so staging tables are regular tables dropped after use.
        staging_name = f"__strata_staging_{table_name}"

        if mode == "overwrite":
            conn.create_table(staging_name, obj=data, overwrite=True)
            conn.raw_sql(
                f"CREATE OR REPLACE TABLE {qualified} "
                f"AS SELECT * FROM {staging_name}"
            )
            conn.drop_table(staging_name, force=True)
        elif mode == "append":
            conn.create_table(staging_name, obj=data, overwrite=True)
            conn.raw_sql(
                f"INSERT INTO {qualified} SELECT * FROM {staging_name}"
            )
            conn.drop_table(staging_name, force=True)
        elif mode == "merge":
            if not merge_keys:
                msg = "merge_keys required for mode='merge'"
                raise ValueError(msg)

            conn.create_table(staging_name, obj=data, overwrite=True)

            on_clause = " AND ".join(
                f"target.{k} = source.{k}" for k in merge_keys
            )
            columns = data.column_names
            update_set = ", ".join(
                f"target.{c} = source.{c}" for c in columns
            )
            insert_cols = ", ".join(columns)
            insert_vals = ", ".join(f"source.{c}" for c in columns)

            merge_sql = (
                f"MERGE INTO {qualified} AS target "
                f"USING {staging_name} AS source "
                f"ON {on_clause} "
                f"WHEN MATCHED THEN UPDATE SET {update_set} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
            conn.raw_sql(merge_sql)
            conn.drop_table(staging_name, force=True)
        else:
            msg = f"Unsupported write mode: {mode}"
            raise ValueError(msg)

    @override
    def read_table(
        self,
        table_name: str,
        version: int | None = None,
    ) -> pa.Table:
        """Read data from a Unity Catalog managed table.

        Args:
            table_name: Logical table name.
            version: Optional version (not supported for Databricks reads).

        Returns:
            PyArrow Table with the data.
        """
        import ibis

        conn = ibis.databricks.connect(
            server_hostname=self.host,
            http_path=self.http_path,
            access_token=self.token,
            catalog=self.catalog,
            database=self.schema_name,
        )
        qualified = self._qualified_name(table_name)
        return conn.table(qualified).to_pyarrow()

    @override
    def drop_table(self, table_name: str) -> None:
        """Drop a Unity Catalog managed table.

        Args:
            table_name: Logical table name to drop.
        """
        import ibis

        conn = ibis.databricks.connect(
            server_hostname=self.host,
            http_path=self.http_path,
            access_token=self.token,
            catalog=self.catalog,
            database=self.schema_name,
        )
        qualified = self._qualified_name(table_name)
        conn.drop_table(qualified, force=True)

    @override
    def delete_range(
        self,
        table_name: str,
        partition_col: str,
        start: str,
        end: str,
    ) -> None:
        """Delete data within a partition range from a Unity Catalog table.

        Args:
            table_name: Logical table name.
            partition_col: Column to filter on.
            start: Range start (inclusive).
            end: Range end (exclusive).
        """
        import ibis

        conn = ibis.databricks.connect(
            server_hostname=self.host,
            http_path=self.http_path,
            access_token=self.token,
            catalog=self.catalog,
            database=self.schema_name,
        )
        qualified = self._qualified_name(table_name)
        conn.raw_sql(
            f"DELETE FROM {qualified} "
            f"WHERE {partition_col} >= '{start}' "
            f"AND {partition_col} < '{end}'"
        )

    @override
    def table_exists(self, table_name: str) -> bool:
        """Check if a table exists in Unity Catalog.

        Args:
            table_name: Logical table name.

        Returns:
            True if the table exists in the catalog.
        """
        import ibis

        conn = ibis.databricks.connect(
            server_hostname=self.host,
            http_path=self.http_path,
            access_token=self.token,
            catalog=self.catalog,
            database=self.schema_name,
        )
        try:
            conn.table(self._qualified_name(table_name))
            return True
        except Exception:  # noqa: BLE001
            return False
