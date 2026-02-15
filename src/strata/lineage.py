"""Column-level lineage tracing for feature definitions.

Traces the data flow from source columns through transforms and
aggregations to the final feature output.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import strata.core as core


@dataclass(frozen=True)
class LineageNode:
    """A node in the column-level lineage graph."""

    column: str  # Column name
    table: str  # Table name (source or feature table)
    transform: str | None = None  # Description of transformation applied


@dataclass(frozen=True)
class FeatureLineage:
    """Complete lineage for a single feature."""

    feature_name: str  # Output feature name
    table_name: str  # Feature table it belongs to
    chain: list[LineageNode] = field(
        default_factory=list
    )  # Ordered: source -> ... -> output
    entity_keys: list[str] = field(
        default_factory=list
    )  # Join keys used in aggregation
    timestamp_field: str | None = None  # Timestamp used for windowing


def trace_feature_lineage(
    feature_name: str,
    table: core.FeatureTable,
) -> FeatureLineage:
    """Trace column-level lineage for a specific feature.

    Inspects FeatureTable metadata (aggregates, custom features) to build
    the lineage chain from source columns to the output feature.

    Args:
        feature_name: Name of the feature to trace.
        table: The FeatureTable containing the feature.

    Returns:
        FeatureLineage with the complete chain from source to output.

    Raises:
        ValueError: If the feature is not found in the table.
    """
    import strata.core as core_mod

    source_name = table.source_name

    # Check aggregates
    for agg in table._aggregates:
        if agg["name"] == feature_name:
            window = agg["window"]
            chain: list[LineageNode] = []

            # If derived table, trace upstream first
            if isinstance(table.source, core_mod.FeatureTable):
                upstream = table.source
                upstream_chain = _trace_upstream(agg["column"], upstream)
                chain.extend(upstream_chain)
            else:
                chain.append(
                    LineageNode(
                        column=agg["column"],
                        table=source_name,
                        transform=None,
                    )
                )

            # Add the aggregation step
            chain.append(
                LineageNode(
                    column=feature_name,
                    table=table.name,
                    transform=f"{agg['function']}({agg['column']}) over {window.days}d window",
                )
            )

            return FeatureLineage(
                feature_name=feature_name,
                table_name=table.name,
                chain=chain,
                entity_keys=list(table.entity.join_keys),
                timestamp_field=table.timestamp_field,
            )

    # Check custom features
    for cf in table._custom_features:
        if cf["name"] == feature_name:
            chain = [
                LineageNode(
                    column="*",
                    table=source_name,
                    transform="custom feature function",
                ),
                LineageNode(
                    column=feature_name,
                    table=table.name,
                    transform="@feature decorator",
                ),
            ]

            return FeatureLineage(
                feature_name=feature_name,
                table_name=table.name,
                chain=chain,
                entity_keys=list(table.entity.join_keys),
                timestamp_field=table.timestamp_field,
            )

    # Check if feature is a passthrough from source (exists in _features
    # but not as aggregate or custom feature -- e.g. entity keys)
    features = object.__getattribute__(table, "_features")
    if feature_name in features:
        chain = [
            LineageNode(
                column=feature_name,
                table=source_name,
                transform=None,
            ),
            LineageNode(
                column=feature_name,
                table=table.name,
                transform="passthrough",
            ),
        ]

        return FeatureLineage(
            feature_name=feature_name,
            table_name=table.name,
            chain=chain,
            entity_keys=list(table.entity.join_keys),
            timestamp_field=table.timestamp_field,
        )

    # Feature not found
    available = list_table_features(table)
    msg = (
        f"Feature '{feature_name}' not found in table '{table.name}'. "
        f"Available features: {', '.join(available) if available else '(none)'}"
    )
    raise ValueError(msg)


def _trace_upstream(
    column_name: str,
    upstream: core.FeatureTable,
) -> list[LineageNode]:
    """Trace a column through an upstream FeatureTable.

    If the column exists as an aggregate or custom feature in the upstream
    table, return its lineage chain. Otherwise return a simple source node.
    """
    # Check if column is an aggregate in upstream
    for agg in upstream._aggregates:
        if agg["name"] == column_name:
            upstream_source = upstream.source_name
            window = agg["window"]
            return [
                LineageNode(
                    column=agg["column"],
                    table=upstream_source,
                    transform=None,
                ),
                LineageNode(
                    column=column_name,
                    table=upstream.name,
                    transform=f"{agg['function']}({agg['column']}) over {window.days}d window",
                ),
            ]

    # Check if column is a custom feature in upstream
    for cf in upstream._custom_features:
        if cf["name"] == column_name:
            upstream_source = upstream.source_name
            return [
                LineageNode(
                    column="*",
                    table=upstream_source,
                    transform="custom feature function",
                ),
                LineageNode(
                    column=column_name,
                    table=upstream.name,
                    transform="@feature decorator",
                ),
            ]

    # Column is not a computed feature in upstream -- treat as passthrough
    return [
        LineageNode(
            column=column_name,
            table=upstream.source_name,
            transform=None,
        ),
    ]


def list_table_features(table: core.FeatureTable) -> list[str]:
    """List all feature names available in a table.

    Returns names from both aggregates and custom features.
    """
    names: list[str] = []
    for agg in table._aggregates:
        names.append(agg["name"])
    for cf in table._custom_features:
        names.append(cf["name"])
    return sorted(names)
