"""Ibis-based compiler for feature definitions.

Compiles FeatureTable definitions into Ibis expression trees and SQL.
The compiler is backend-agnostic -- it builds expressions, not connections.
"""

from __future__ import annotations

import dataclasses
from datetime import timedelta
from typing import TYPE_CHECKING

import ibis
import ibis.expr.datatypes as dt
import ibis.expr.types as ir

if TYPE_CHECKING:
    import strata.core as core


# Map function names to ibis aggregation methods
_AGG_FUNCTIONS: dict[str, str] = {
    "sum": "sum",
    "count": "count",
    "avg": "mean",
    "min": "min",
    "max": "max",
    "count_distinct": "nunique",
}

# Map strata dtype strings to ibis data types
_DTYPE_MAP: dict[str, dt.DataType] = {
    "int64": dt.int64,
    "int32": dt.int32,
    "float64": dt.float64,
    "float32": dt.float32,
    "string": dt.string,
    "bool": dt.boolean,
    "datetime": dt.timestamp,
    "date": dt.date,
}


@dataclasses.dataclass(frozen=True)
class CompiledQuery:
    """Result of compiling a FeatureTable to SQL via Ibis."""

    sql: str
    ibis_expr: ir.Table
    table_name: str
    source_tables: list[str]


class IbisCompiler:
    """Compiles FeatureTable definitions to Ibis expressions and SQL.

    Stateless compiler -- does not manage backend connections.
    Builds Ibis expression trees from FeatureTable definitions and
    renders them to SQL using the DuckDB dialect.
    """

    def compile_table(
        self,
        table: core.FeatureTable,
        source_schema: dict[str, str] | None = None,
        date_range: tuple[object, object] | None = None,
        *,
        dialect: str = "duckdb",
    ) -> CompiledQuery:
        """Compile a FeatureTable into a CompiledQuery.

        Args:
            table: The FeatureTable to compile.
            source_schema: Optional column-name-to-dtype mapping from the
                actual data source. When provided (e.g. by the build engine),
                the compiler uses the real schema instead of inferring one.
                Keys are column names, values are strata dtype strings
                (e.g. ``{"user_id": "string", "amount": "float64"}``).
            date_range: Optional (start, end) tuple for filtering source data
                by the table's timestamp_field. Applied before transforms and
                aggregation so that the timestamp column is still available.
                Start is inclusive, end is exclusive.

        Returns:
            CompiledQuery with SQL, Ibis expression, table name,
            and list of source table names.
        """
        expr = self._build_expression(
            table, source_schema=source_schema, date_range=date_range
        )

        import strata.core as core_module

        if isinstance(table.source, core_module.FeatureTable):
            source_tables = [table.source.name]
        else:
            source_tables = [table.source_name]

        return CompiledQuery(
            sql=ibis.to_sql(expr, dialect=dialect),
            ibis_expr=expr,
            table_name=table.name,
            source_tables=source_tables,
        )

    def _build_expression(
        self,
        table: core.FeatureTable,
        source_schema: dict[str, str] | None = None,
        date_range: tuple[object, object] | None = None,
    ) -> ir.Table:
        """Build an Ibis expression tree from a FeatureTable.

        Execution order: source -> date_range_filter -> transforms -> aggregates/custom_features
        """
        import strata.core as core_module

        # Build source expression
        if source_schema is not None:
            schema = {
                col: _DTYPE_MAP.get(dtype, dt.string)
                for col, dtype in source_schema.items()
            }
        else:
            schema = self._infer_schema(table)

        if isinstance(table.source, core_module.FeatureTable):
            expr = ibis.table(schema=schema, name=table.source.name)
        else:
            expr = ibis.table(schema=schema, name=table.source_name)

        # Apply date range filter before transforms (timestamp col still available)
        if date_range is not None and table.timestamp_field is not None:
            start, end = date_range
            ts_col = expr[table.timestamp_field]
            expr = expr.filter((ts_col >= start) & (ts_col < end))

        # Apply transforms first (filter/reshape the source)
        for transform_func in table._transforms:
            expr = transform_func(expr)

        # Apply aggregates if present
        if table._aggregates:
            expr = self._apply_aggregates(expr, table)

        # Apply custom features
        for custom_def in table._custom_features:
            name: str = custom_def["name"]
            func = custom_def["func"]
            col_expr = func(expr)
            expr = expr.mutate(**{name: col_expr})

        return expr

    def _infer_schema(self, table: core.FeatureTable) -> dict[str, dt.DataType]:
        """Infer an Ibis schema from FeatureTable column references."""
        schema: dict[str, dt.DataType] = {}

        # Entity join keys (default to string)
        for key in table.entity.join_keys:
            schema[key] = dt.string

        # Timestamp field
        if table.timestamp_field is not None:
            schema[table.timestamp_field] = dt.timestamp

        # Aggregate source columns -- default to float64 (most permissive
        # numeric type). The field dtype describes the aggregate *output*,
        # not the source column, so we can't use it to infer the source type.
        for agg_def in table._aggregates:
            column = agg_def["column"]
            if column not in schema:
                schema[column] = dt.float64

        return schema

    def _apply_aggregates(
        self, expr: ir.Table, table: core.FeatureTable
    ) -> ir.Table:
        """Compile aggregate() definitions using trailing range windows.

        Uses Ibis trailing_range_window to compute rolling aggregates per
        (entity, timestamp) combination. This produces one output row per
        source row with correct rolling aggregate values, enabling PIT
        joins for offline training and time-series builds.
        """
        if table.timestamp_field is None:
            msg = (
                f"FeatureTable '{table.name}' defines aggregates but has no timestamp_field. "
                f"Windowed aggregations require a timestamp_field for ordering."
            )
            raise ValueError(msg)

        group_keys = list(table.entity.join_keys)
        ts_field = table.timestamp_field

        for agg_def in table._aggregates:
            name: str = agg_def["name"]
            column: str = agg_def["column"]
            function: str = agg_def["function"]
            window: timedelta = agg_def["window"]

            if function not in _AGG_FUNCTIONS:
                msg = (
                    f"Unsupported aggregation function '{function}'. "
                    f"Supported: {', '.join(sorted(_AGG_FUNCTIONS))}."
                )
                raise ValueError(msg)

            ibis_method = _AGG_FUNCTIONS[function]
            col_ref = expr[column]

            # Trailing range window: aggregate over the last N days per entity
            win = ibis.trailing_range_window(
                preceding=ibis.interval(days=window.days),
                order_by=ts_field,
                group_by=group_keys,
            )
            agg_col = getattr(col_ref, ibis_method)().over(win)
            expr = expr.mutate(**{name: agg_col})

        # Select entity keys + timestamp + aggregate features (drop raw columns)
        output_cols = (
            group_keys + [ts_field] + [a["name"] for a in table._aggregates]
        )
        return expr.select(output_cols).distinct()
