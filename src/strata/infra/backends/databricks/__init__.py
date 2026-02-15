"""Databricks backend for production workloads via Unity Catalog."""

from __future__ import annotations

import strata.infra.backends.databricks.backend as backend
import strata.infra.backends.databricks.source as source

DatabricksBackend = backend.DatabricksBackend
DatabricksSourceConfig = source.DatabricksSourceConfig

__all__ = ["DatabricksBackend", "DatabricksSourceConfig"]
