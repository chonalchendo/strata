"""S3 storage configuration for delta-rs.

Provides bucket, prefix, and optional explicit credentials.
When credentials are omitted, delta-rs uses ambient AWS credentials
(environment variables, AWS profile, instance role).
"""

from __future__ import annotations

from typing import Literal, override

import strata.infra.storage.base as base


class S3Storage(base.BaseStorage):
    """S3 storage configuration.

    Configuration example::

        storage:
          kind: s3
          bucket: my-feature-store
          prefix: features/dev
          region: us-east-1

    Attributes:
        bucket: S3 bucket name.
        prefix: Optional prefix within the bucket (no leading/trailing slashes).
        region: AWS region. When None, delta-rs uses ambient region.
        access_key_id: Explicit AWS access key for CI/cross-account.
        secret_access_key: Explicit AWS secret key for CI/cross-account.
    """

    kind: Literal["s3"] = "s3"
    bucket: str
    prefix: str = ""
    region: str | None = None
    access_key_id: str | None = None
    secret_access_key: str | None = None

    @override
    def table_uri(self, table_name: str) -> str:
        """Return the S3 URI for a named table.

        Strips leading/trailing slashes from prefix to avoid double slashes.

        Args:
            table_name: Logical table name.

        Returns:
            URI like ``s3://bucket/prefix/table_name``.
        """
        prefix = self.prefix.strip("/")
        if prefix:
            return f"s3://{self.bucket}/{prefix}/{table_name}"
        return f"s3://{self.bucket}/{table_name}"

    @override
    def storage_options(self) -> dict[str, str]:
        """Return AWS credentials/options for delta-rs.

        Only includes keys that are explicitly set. Missing keys
        cause delta-rs to fall back to ambient AWS credentials.

        Returns:
            Dict with AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
            as available.
        """
        opts: dict[str, str] = {}
        if self.region is not None:
            opts["AWS_REGION"] = self.region
        if self.access_key_id is not None:
            opts["AWS_ACCESS_KEY_ID"] = self.access_key_id
        if self.secret_access_key is not None:
            opts["AWS_SECRET_ACCESS_KEY"] = self.secret_access_key
        return opts
