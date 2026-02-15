"""GCS storage configuration for delta-rs.

Provides bucket, prefix, and optional service account key path.
When the key is omitted, delta-rs uses Application Default Credentials (ADC).
"""

from __future__ import annotations

from typing import Literal, override

import strata.infra.storage.base as base


class GCSStorage(base.BaseStorage):
    """GCS storage configuration.

    Configuration example::

        storage:
          kind: gcs
          bucket: my-feature-store
          prefix: features/dev

    Attributes:
        bucket: GCS bucket name.
        prefix: Optional prefix within the bucket (no leading/trailing slashes).
        service_account_key: Path to service account JSON. When None,
            delta-rs uses Application Default Credentials (ADC).
    """

    kind: Literal["gcs"] = "gcs"
    bucket: str
    prefix: str = ""
    service_account_key: str | None = None

    @override
    def table_uri(self, table_name: str) -> str:
        """Return the GCS URI for a named table.

        Strips leading/trailing slashes from prefix to avoid double slashes.

        Args:
            table_name: Logical table name.

        Returns:
            URI like ``gs://bucket/prefix/table_name``.
        """
        prefix = self.prefix.strip("/")
        if prefix:
            return f"gs://{self.bucket}/{prefix}/{table_name}"
        return f"gs://{self.bucket}/{table_name}"

    @override
    def storage_options(self) -> dict[str, str]:
        """Return GCS credentials/options for delta-rs.

        Only includes keys that are explicitly set. Missing keys
        cause delta-rs to fall back to Application Default Credentials.

        Returns:
            Dict with GOOGLE_SERVICE_ACCOUNT_KEY if set.
        """
        opts: dict[str, str] = {}
        if self.service_account_key is not None:
            opts["GOOGLE_SERVICE_ACCOUNT_KEY"] = self.service_account_key
        return opts
