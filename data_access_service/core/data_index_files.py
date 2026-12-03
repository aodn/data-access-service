"""Find the data-index files of a collection in the data-index S3 Tables.

The collection-mapping table has one row per file version, with its collection
uuid, time range and bounding box. It also keeps old versions and deleted
files, so we join the live file inventory to keep the current files only.
We pick whole files that overlap the request; the files are not cut.

A collection has one key for its data-index files: ORIGINAL_NETCDF_KEY.
The table's physical_dataset_id is not used: the data team says it is a
system placeholder (always __DEFAULT__), not meant for users.
"""

from typing import Any, Dict, List, Optional

import pandas as pd

from data_access_service.core.descriptor import Coordinate, TimeRange
from data_access_service.core.duckdbclients.dataindexclients import (
    DataIndexDuckDBClient,
)
from data_access_service.models.bounding_box import BoundingBox
from data_access_service.models.data_index_types import (
    DataIndexProperties,
    DataIndexFile,
)

# Value of the table's ``format`` column for a NetCDF file.
NETCDF_FORMAT = "nc"

# The one key of a collection's data-index files, like the dataset
# name of a cloud-optimised collection.
ORIGINAL_NETCDF_KEY = "original_netcdfs"


def _time_sql(column: str) -> str:
    """Parse the time text. It comes in several formats, so try two parsers.

    A value neither can read (e.g. a plain number of days) becomes NULL.
    """
    return (
        f"coalesce(TRY_CAST({column} AS TIMESTAMPTZ), "
        f"TRY_STRPTIME({column}, '%Y%m%dT%H%M%SZ'))"
    )


def _files_sql(table: str, live_table: Optional[str] = None) -> str:
    """CTE ``f``: the NetCDF rows of one uuid, with parsed times.

    With ``live_table``, an inner join drops old versions and deleted files.
    Binds the uuid and the format. Column order matches DataIndexFile.
    """
    join = (
        f"JOIN {live_table} s ON s.bucket = m.bucket AND s.key = m.key"
        " AND s.version_id = m.version_id"
        if live_table
        else ""
    )
    return f"""
        WITH f AS (
            SELECT m.bucket, m.key,
                   {_time_sql("m.time_coverage_start")} AS t_start,
                   {_time_sql("m.time_coverage_end")} AS t_end,
                   m.geospatial_lat_min AS lat_min,
                   m.geospatial_lat_max AS lat_max,
                   m.geospatial_lon_min AS lon_min,
                   m.geospatial_lon_max AS lon_max
            FROM {table} m
            {join}
            WHERE m.metadata_uuid = ? AND m.format = ?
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
    params: List[Any] = [uuid, NETCDF_FORMAT]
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

    files_sql = _files_sql(client.qualified_table, client.qualified_s3_metadata_table)
    rows = client.execute(
        f"{files_sql} SELECT * FROM f WHERE {' AND '.join(where)} ORDER BY key",
        params,
    ).fetchall()

    return [DataIndexFile(*row) for row in rows]
