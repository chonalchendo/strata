"""Base class for cloud storage configurations.

Storage configs define where data lives (bucket, prefix) and provide
credentials/options for delta-rs to access cloud storage.
"""

from __future__ import annotations

import abc

import pydantic as pdt


class BaseStorage(abc.ABC, pdt.BaseModel, strict=True, frozen=True, extra="forbid"):
    """Abstract base for cloud storage configurations.

    Each concrete storage class (S3, GCS) provides:
    - ``table_uri(table_name)`` -- full URI for a named table
    - ``storage_options()`` -- credentials dict for delta-rs

    Storage is an optional override on EnvironmentSettings. When absent,
    the backend uses its default data location (e.g., local filesystem
    for DuckDB).
    """

    kind: str

    @abc.abstractmethod
    def table_uri(self, table_name: str) -> str:
        """Return the full URI for a named table.

        Args:
            table_name: Logical table name.

        Returns:
            Full URI (e.g., ``s3://bucket/prefix/table_name``).
        """
        ...

    @abc.abstractmethod
    def storage_options(self) -> dict[str, str]:
        """Return credentials/options dict for delta-rs.

        Keys follow the delta-rs convention (e.g., ``AWS_REGION``,
        ``AWS_ACCESS_KEY_ID``). Returns an empty dict when using
        ambient credentials.

        Returns:
            Dict of storage options for delta-rs.
        """
        ...
