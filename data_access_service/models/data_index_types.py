from dataclasses import dataclass
from datetime import datetime

from data_access_service.core.descriptor import Coordinate, TimeRange


@dataclass(frozen=True)
class DataIndexFile:
    """One data-index file that matches the user's request."""

    bucket: str
    key: str
    time_coverage_start: datetime | None
    time_coverage_end: datetime | None
    lat_min: float | None
    lat_max: float | None
    lon_min: float | None
    lon_max: float | None
    # Object size in bytes from the original-file mapping, None when unknown.
    size: int | None = None


@dataclass(frozen=True)
class DataIndexSizeSummary:
    """Aggregate size of files matching the request."""

    file_count: int
    total_size: int  # Sum of known sizes, 0 when none.
    missing_size_count: int  # Matched files whose size is NULL.


@dataclass(frozen=True)
class DataIndexProperties:
    """The time and area that a collection's data-index files cover.

    Each part is None when no file has it. Lon is as stored, so it can be 0-360.
    """

    time: TimeRange | None
    lat: Coordinate | None
    lng: Coordinate | None
    href: str | None


@dataclass(frozen=True)
class DataIndexConfig:
    """S3 Tables catalog the data-index DuckDB client attaches.

    ``table_bucket_arn`` is the bucket ARN from the S3 Tables console
    (``arn:aws:s3tables:region:account:bucket/name``). DuckDB's iceberg
    extension attaches that ARN with ``ENDPOINT_TYPE s3_tables``.
    """

    region: str
    table_bucket: str
    namespace: str
    table_name: str
    original_files_table_name: str
    # The live inventory of the files (one row per current file version).
    s3_metadata_namespace: str
    s3_metadata_table_name: str
    table_bucket_arn: str
    catalog_name: str
    memory_limit: str
    batch_memory_limit: str
    threads: int
