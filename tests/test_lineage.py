"""Tests for column-level lineage tracing engine."""

from __future__ import annotations

from datetime import timedelta

import pytest

import strata.core as core
import strata.infra.backends.local.storage as local
import strata.lineage as lineage_mod
import strata.sources as sources


@pytest.fixture
def user_entity():
    return core.Entity(name="user", join_keys=["user_id"])


@pytest.fixture
def transactions_source():
    return sources.BatchSource(
        name="transactions",
        config=local.LocalSourceConfig(path="data/transactions.parquet"),
    )


@pytest.fixture
def user_features(user_entity, transactions_source):
    ft = core.FeatureTable(
        name="user_features",
        source=transactions_source,
        entity=user_entity,
        timestamp_field="event_timestamp",
    )
    ft.aggregate(
        name="spend_90d",
        field=core.Field(dtype="float64"),
        column="amount",
        function="sum",
        window=timedelta(days=90),
    )
    ft.aggregate(
        name="txn_count_30d",
        field=core.Field(dtype="int64"),
        column="amount",
        function="count",
        window=timedelta(days=30),
    )
    return ft


class TestTraceAggregateLineage:
    def test_trace_aggregate_lineage(self, user_features):
        """Traces an aggregate feature back to source column."""
        result = lineage_mod.trace_feature_lineage("spend_90d", user_features)

        assert result.feature_name == "spend_90d"
        assert result.table_name == "user_features"
        assert len(result.chain) == 2

        # Source node
        assert result.chain[0].column == "amount"
        assert result.chain[0].table == "transactions"
        assert result.chain[0].transform is None

        # Aggregation node
        assert result.chain[1].column == "spend_90d"
        assert result.chain[1].table == "user_features"
        assert "sum(amount)" in result.chain[1].transform
        assert "90d window" in result.chain[1].transform

    def test_trace_aggregate_entity_keys(self, user_features):
        """Lineage includes entity keys used in aggregation."""
        result = lineage_mod.trace_feature_lineage("spend_90d", user_features)

        assert result.entity_keys == ["user_id"]
        assert result.timestamp_field == "event_timestamp"


class TestTraceCustomFeatureLineage:
    def test_trace_custom_feature_lineage(
        self, user_entity, transactions_source
    ):
        """Traces a @feature-decorated feature."""
        ft = core.FeatureTable(
            name="user_features",
            source=transactions_source,
            entity=user_entity,
            timestamp_field="event_timestamp",
        )

        @ft.feature(name="spend_velocity", field=core.Field(dtype="float64"))
        def spend_velocity(t):
            return t.amount * 2

        result = lineage_mod.trace_feature_lineage("spend_velocity", ft)

        assert result.feature_name == "spend_velocity"
        assert result.table_name == "user_features"
        assert len(result.chain) == 2

        # Custom features trace from * (all columns)
        assert result.chain[0].column == "*"
        assert result.chain[0].table == "transactions"
        assert result.chain[0].transform == "custom feature function"

        # Output node
        assert result.chain[1].column == "spend_velocity"
        assert result.chain[1].transform == "@feature decorator"


class TestListTableFeatures:
    def test_list_table_features(self, user_features):
        """Lists all features (aggregates + custom) in sorted order."""
        features = lineage_mod.list_table_features(user_features)

        assert features == ["spend_90d", "txn_count_30d"]

    def test_list_empty_table(self, user_entity, transactions_source):
        """Lists no features for a table with no aggregates or custom features."""
        ft = core.FeatureTable(
            name="empty_table",
            source=transactions_source,
            entity=user_entity,
        )
        features = lineage_mod.list_table_features(ft)
        assert features == []

    def test_list_mixed_features(self, user_entity, transactions_source):
        """Lists both aggregates and custom features, sorted."""
        ft = core.FeatureTable(
            name="mixed",
            source=transactions_source,
            entity=user_entity,
            timestamp_field="event_timestamp",
        )
        ft.aggregate(
            name="total_spend",
            field=core.Field(dtype="float64"),
            column="amount",
            function="sum",
            window=timedelta(days=90),
        )

        @ft.feature(name="avg_ratio", field=core.Field(dtype="float64"))
        def avg_ratio(t):
            return t.amount

        features = lineage_mod.list_table_features(ft)
        assert features == ["avg_ratio", "total_spend"]


class TestTraceDerivedTable:
    def test_trace_derived_table(self, user_entity, transactions_source):
        """Traces through a derived table (FeatureTable -> FeatureTable chain)."""
        # Upstream table
        upstream = core.FeatureTable(
            name="user_txns",
            source=transactions_source,
            entity=user_entity,
            timestamp_field="event_timestamp",
        )
        upstream.aggregate(
            name="spend_90d",
            field=core.Field(dtype="float64"),
            column="amount",
            function="sum",
            window=timedelta(days=90),
        )

        # Derived table sourcing from upstream
        derived = core.FeatureTable(
            name="user_risk",
            source=upstream,
            entity=user_entity,
            timestamp_field="event_timestamp",
        )
        derived.aggregate(
            name="risk_score",
            field=core.Field(dtype="float64"),
            column="spend_90d",
            function="avg",
            window=timedelta(days=30),
        )

        result = lineage_mod.trace_feature_lineage("risk_score", derived)

        assert result.feature_name == "risk_score"
        assert result.table_name == "user_risk"

        # Chain should have 3 nodes: source -> upstream agg -> derived agg
        assert len(result.chain) == 3

        # Original source
        assert result.chain[0].column == "amount"
        assert result.chain[0].table == "transactions"

        # Upstream aggregation
        assert result.chain[1].column == "spend_90d"
        assert result.chain[1].table == "user_txns"
        assert "sum(amount)" in result.chain[1].transform

        # Derived aggregation
        assert result.chain[2].column == "risk_score"
        assert result.chain[2].table == "user_risk"
        assert "avg(spend_90d)" in result.chain[2].transform


class TestFeatureNotFound:
    def test_feature_not_found_error(self, user_features):
        """Raises ValueError for nonexistent feature."""
        with pytest.raises(ValueError, match="nonexistent"):
            lineage_mod.trace_feature_lineage("nonexistent", user_features)

    def test_error_message_lists_available(self, user_features):
        """Error message includes available feature names."""
        with pytest.raises(ValueError, match="spend_90d"):
            lineage_mod.trace_feature_lineage("missing", user_features)


class TestLineageChainStructure:
    def test_chain_starts_with_source(self, user_features):
        """First node in chain should be the source column."""
        result = lineage_mod.trace_feature_lineage("spend_90d", user_features)

        first = result.chain[0]
        assert first.table == "transactions"
        assert first.transform is None

    def test_chain_ends_with_output(self, user_features):
        """Last node in chain should be the output feature."""
        result = lineage_mod.trace_feature_lineage("spend_90d", user_features)

        last = result.chain[-1]
        assert last.column == "spend_90d"
        assert last.table == "user_features"
        assert last.transform is not None

    def test_count_aggregate_window_description(self, user_features):
        """Count aggregate shows correct window description."""
        result = lineage_mod.trace_feature_lineage(
            "txn_count_30d", user_features
        )

        last = result.chain[-1]
        assert "count(amount)" in last.transform
        assert "30d window" in last.transform
