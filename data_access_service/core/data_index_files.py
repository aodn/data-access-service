"""Find the data-index files of a collection in the data-index S3 Tables.

The original-file mapping supplies collection UUIDs, time ranges, bounding
boxes and file sizes. We join the live file inventory to select current
versions and return whole files that overlap the request.

A collection has one key for its data-index files: ORIGINAL_NETCDF_KEY.
The table's physical_dataset_id is not used: the data team says it is a
system placeholder (always __DEFAULT__), not meant for users.
"""

from typing import Any, Dict, List, Optional

import pandas as pd

from data_access_service.core.constants import NON_SPECIFIED
from data_access_service.core.descriptor import Coordinate, TimeRange
from data_access_service.core.duckdbclients.dataindexclients import (
    DataIndexDuckDBClient,
)
from data_access_service.models.bounding_box import BoundingBox
from data_access_service.models.data_index_types import (
    DataIndexProperties,
    DataIndexFile,
    DataIndexSizeSummary,
)
from data_access_service.utils.date_time_utils import (
    resolve_non_specified_dates,
    to_utc_bounds,
)

# Value of the table's ``format`` column for a NetCDF file.
NETCDF_FORMAT = "nc"

# The one key of a collection's data-index files, like the dataset
# name of a cloud-optimised collection.
ORIGINAL_NETCDF_KEY = "original_netcdfs"

_ESTIMATE_CACHE_TABLE = "memory.main.original_netcdf_estimate_files"
_SIZE_AGGREGATES = (
    "count(*), coalesce(sum(size), 0), count(*) FILTER (WHERE size IS NULL)"
)


def _time_sql(column: str) -> str:
    """Parse the time text. It comes in several formats, so try two parsers.

    A value neither can read (e.g. a plain number of days) becomes NULL.
    """
    return (
        f"coalesce(TRY_CAST({column} AS TIMESTAMPTZ), "
        f"TRY_STRPTIME({column}, '%Y%m%dT%H%M%SZ'))"
    )


def _current_files_sql(client: DataIndexDuckDBClient, predicate: str) -> str:
    """CTE ``f`` with current NetCDF files and parsed times. Binds format first."""
    return f"""
        WITH f AS (
            SELECT m.metadata_uuid, m.bucket, m.key,
                   {_time_sql("m.time_coverage_start")} AS t_start,
                   {_time_sql("m.time_coverage_end")} AS t_end,
                   m.geospatial_lat_min AS lat_min,
                   m.geospatial_lat_max AS lat_max,
                   m.geospatial_lon_min AS lon_min,
                   m.geospatial_lon_max AS lon_max,
                   m.size
            FROM {client.qualified_original_files_table} m
            JOIN {client.qualified_s3_metadata_table} s
              ON s.bucket = m.bucket AND s.key = m.key AND s.version_id = m.version_id
            WHERE m.format = ? AND {predicate}
        )
    """


def _bbox_sql(bboxes: List[BoundingBox], params: List[Any]) -> str:
    """True when the file's bbox overlaps at least one request bbox.

    Some files store lon in 0-360, so each request lon is also tried + 360.
    Appends the bound values to ``params``.
    """
    groups = []
    for bbox in bboxes:
        groups.append(
            "(lat_min <= ? AND lat_max >= ?"
            " AND ((lon_min <= ? AND lon_max >= ?)"
            " OR (lon_min <= ? + 360 AND lon_max >= ? + 360)))"
        )
        params += [
            bbox.max_lat,
            bbox.min_lat,
            bbox.max_lon,
            bbox.min_lon,
            bbox.max_lon,
            bbox.min_lon,
        ]
    return "(" + " OR ".join(groups) + ")"


def _day_sql(expr: str) -> str:
    """The day of a timestamp as a ``YYYYMMDD`` number (the session is UTC)."""
    return f"CAST(strftime({expr}, '%Y%m%d') AS INTEGER)"


def _prefix_bounds(prefix: str) -> tuple[str, str]:
    """Return (prefix, upper) where upper is the last char incremented by one code point."""
    if not prefix:
        raise ValueError("prefix cannot be empty")
    return (prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1))


def _filter_sql(
    start: Optional[pd.Timestamp],
    end: Optional[pd.Timestamp],
    bboxes: Optional[List[BoundingBox]],
    params: List[Any],
) -> str:
    """Build WHERE clause for time and area filters, appending params."""
    # TRUE keeps the WHERE valid when there is no filter.
    where = ["TRUE"]
    if start is not None:
        where.append("(t_end IS NULL OR t_end >= ?)")
        params.append(start)
    if end is not None:
        where.append("(t_start IS NULL OR t_start <= ?)")
        params.append(end)
    if bboxes:
        no_bbox = " OR ".join(
            f"{column} IS NULL"
            for column in ("lat_min", "lat_max", "lon_min", "lon_max")
        )
        where.append(f"({no_bbox} OR {_bbox_sql(bboxes, params)})")
    return " AND ".join(where)


def list_data_index_coverage(
    client: DataIndexDuckDBClient,
) -> Dict[str, DataIndexProperties]:
    """The data-index uuids (uuids with NetCDF files), each with its coverage.

    Times and boxes are read the same way as the download filter, so a filter
    is shown only when it can change the file list. For the metadata
    endpoint, so no join with the live inventory.
    """
    rows = client.execute(
        f"""
        WITH f AS (
            SELECT metadata_uuid,
                   {_time_sql("time_coverage_start")} AS t_start,
                   {_time_sql("time_coverage_end")} AS t_end,
                   geospatial_lat_min AS lat_min,
                   geospatial_lat_max AS lat_max,
                   geospatial_lon_min AS lon_min,
                   geospatial_lon_max AS lon_max,
                   (geospatial_lat_min IS NOT NULL
                    AND geospatial_lat_max IS NOT NULL
                    AND geospatial_lon_min IS NOT NULL
                    AND geospatial_lon_max IS NOT NULL) AS has_box
            FROM {client.qualified_table}
            WHERE format = ? AND metadata_uuid IS NOT NULL
        )
        SELECT metadata_uuid,
            {_day_sql("min(coalesce(t_start, t_end))")},
            {_day_sql("max(coalesce(t_end, t_start))")},
            min(lat_min) FILTER (WHERE has_box),
            max(lat_max) FILTER (WHERE has_box),
            min(lon_min) FILTER (WHERE has_box),
            max(lon_max) FILTER (WHERE has_box)
        FROM f
        GROUP BY metadata_uuid
        """,
        [NETCDF_FORMAT],
    ).fetchall()
    return {
        uuid: DataIndexProperties(
            href=client.s3_href,
            time=TimeRange(day_min, day_max) if day_min is not None else None,
            lat=Coordinate(lat_min, lat_max) if lat_min is not None else None,
            lng=Coordinate(lon_min, lon_max) if lon_min is not None else None,
        )
        for uuid, day_min, day_max, lat_min, lat_max, lon_min, lon_max in rows
    }


def data_index_time_window(
    start_date: str, end_date: str
) -> tuple[Optional[pd.Timestamp], Optional[pd.Timestamp]]:
    """The request's UTC bounds; None for a side left "non-specified"."""
    # to_utc_bounds needs both sides, so an open side is filled, then dropped.
    start, end = to_utc_bounds(*resolve_non_specified_dates(start_date, end_date))
    return (
        None if start_date == NON_SPECIFIED else start,
        None if end_date == NON_SPECIFIED else end,
    )


def find_data_index_files(
    client: DataIndexDuckDBClient,
    uuid: str,
    start: Optional[pd.Timestamp] = None,
    end: Optional[pd.Timestamp] = None,
    bboxes: Optional[List[BoundingBox]] = None,
) -> List[DataIndexFile]:
    """The current files of ``uuid`` that overlap ``start..end`` and any of ``bboxes``.

    A file with no time in the index skips the time filter, and a file with no
    bbox skips the area filter, so it is always listed. The portal shows a
    filter only when a file of the collection has it (list_data_index_coverage).

    :param start: the request start; None means no lower time bound
    :param end: the request end; None means no upper time bound
    :param bboxes: the request area; empty or None means no area filter
    """
    params: List[Any] = [NETCDF_FORMAT, uuid]
    files_sql = _current_files_sql(client, "m.metadata_uuid = ?")
    where = _filter_sql(start, end, bboxes, params)
    rows = client.execute(
        f"{files_sql} "
        "SELECT bucket, key, t_start, t_end, lat_min, lat_max, lon_min, lon_max, size "
        f"FROM f WHERE {where} ORDER BY key",
        params,
    ).fetchall()

    return [DataIndexFile(*row) for row in rows]


def summarise_data_index_files(
    client: DataIndexDuckDBClient,
    uuid: str,
    start: Optional[pd.Timestamp] = None,
    end: Optional[pd.Timestamp] = None,
    bboxes: Optional[List[BoundingBox]] = None,
    key_prefix: Optional[str] = None,
) -> DataIndexSizeSummary:
    """Same file selection as find_data_index_files, but returns three numbers instead of every row.

    When ``key_prefix`` is given, only files whose key starts with that prefix
    are counted (limits the inventory read to keys under that prefix).
    """
    params: List[Any] = [NETCDF_FORMAT, uuid]
    predicate = "m.metadata_uuid = ?"
    if key_prefix is not None:
        predicate += " AND s.key >= ? AND s.key < ?"
        params.extend(_prefix_bounds(key_prefix))
    files_sql = _current_files_sql(client, predicate)
    where = _filter_sql(start, end, bboxes, params)
    row = client.execute(
        f"{files_sql} SELECT {_SIZE_AGGREGATES} FROM f WHERE {where}",
        params,
    ).fetchone()

    return DataIndexSizeSummary(*row)


def load_data_index_estimate_cache(client: DataIndexDuckDBClient) -> None:
    """Load the fields estimates use into an in-memory table shared by cursors."""
    files_sql = _current_files_sql(client, "m.metadata_uuid IS NOT NULL")
    client.execute(
        f"CREATE OR REPLACE TABLE {_ESTIMATE_CACHE_TABLE} AS {files_sql} "
        "SELECT metadata_uuid, size, t_start, t_end, lat_min, lat_max, lon_min, lon_max "
        "FROM f",
        [NETCDF_FORMAT],
    )
    # Flush the in-memory table's row groups to apply column compression.
    client.execute("CHECKPOINT memory")


def summarise_cached_data_index_files(
    client: DataIndexDuckDBClient,
    uuid: str,
    start: Optional[pd.Timestamp] = None,
    end: Optional[pd.Timestamp] = None,
    bboxes: Optional[List[BoundingBox]] = None,
) -> DataIndexSizeSummary:
    """Summarise the matching files from the startup snapshot."""
    params: List[Any] = [uuid]
    where = _filter_sql(start, end, bboxes, params)
    row = client.execute(
        f"SELECT {_SIZE_AGGREGATES} FROM {_ESTIMATE_CACHE_TABLE} "
        f"WHERE metadata_uuid = ? AND {where}",
        params,
    ).fetchone()
    return DataIndexSizeSummary(*row)
