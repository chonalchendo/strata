"""Cloud storage configuration for Strata backends.

Storage configs define where data lives (S3, GCS) and provide
credentials/options for delta-rs to access cloud storage.
"""

import strata.infra.storage.base as base
import strata.infra.storage.gcs as gcs
import strata.infra.storage.s3 as s3

BaseStorage = base.BaseStorage
S3Storage = s3.S3Storage
GCSStorage = gcs.GCSStorage

__all__ = ["BaseStorage", "GCSStorage", "S3Storage"]
