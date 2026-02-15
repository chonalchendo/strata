"""Databricks source configuration for Unity Catalog tables."""

from __future__ import annotations

import pydantic as pdt

import strata.infra.backends.base as base


class DatabricksSourceConfig(base.BaseSourceConfig):
    """Unity Catalog source configuration.

    Points to a table in Databricks Unity Catalog.
    The table must already exist (created via Terraform or manual setup).

    Example::

        import strata.infra.backends.databricks.source as databricks_source

        config = databricks_source.DatabricksSourceConfig(
            catalog="production",
            schema_name="raw",
            table="transactions",
        )
        # config.qualified_name -> "production.raw.transactions"
    """

    catalog: str = pdt.Field(description="Unity Catalog catalog name")
    schema_name: str = pdt.Field(description="Unity Catalog schema name")
    table: str = pdt.Field(description="Table name within the schema")

    @property
    def qualified_name(self) -> str:
        """Return the fully-qualified Unity Catalog table path."""
        return f"{self.catalog}.{self.schema_name}.{self.table}"
