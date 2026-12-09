"""Estimate original_netcdfs download size from the cached data-index files.

The estimate sums the sizes recorded in the original-file mapping for the
files the original_netcdfs download selects. It excludes ZIP overhead.
"""

import logging
import time
from typing import Optional, Union

from data_access_service.core import data_index
from data_access_service.core.data_index_files import (
    ORIGINAL_NETCDF_KEY,
    data_index_time_window,
    summarise_cached_data_index_files,
)
from data_access_service.utils.cancellation import Cancellation, raise_if_client_gone
from data_access_service.utils.subset_request_resolver import resolve_bboxes

log = logging.getLogger(__name__)


def estimate_original_netcdfs(
    uuid: str,
    start_date: str,
    end_date: str,
    multi_polygon: Union[str, dict, None],
    output_format: str,
    cancellation: Optional[Cancellation] = None,
) -> Optional[dict]:
    """Estimate the size of an original_netcdfs download for the given request.

    Returns None when uuid is not a data-index uuid (no original NetCDF files).
    Raises ValueError when output_format is not "netcdf". Raises ClientGoneError
    when the client disconnected. original_netcdfs is the only key of a
    data-index collection, so it is never estimated together with other keys.
    """
    if output_format != "netcdf":
        raise ValueError(
            "only netcdf output format is supported for original_netcdfs, "
            f"got '{output_format}'"
        )

    if data_index.get_data_index_properties(uuid) is None:
        return None

    start, end = data_index_time_window(start_date, end_date)
    bboxes = resolve_bboxes(multi_polygon)

    raise_if_client_gone(cancellation)

    t0 = time.perf_counter()
    client = data_index._get_client()
    summary = summarise_cached_data_index_files(client, uuid, start, end, bboxes)
    elapsed = time.perf_counter() - t0

    log.info(
        "data-index estimate for %s: %d files, %d bytes, %d missing size, %.3f seconds",
        uuid,
        summary.file_count,
        summary.total_size,
        summary.missing_size_count,
        elapsed,
    )

    notes = (
        f"{summary.file_count} files; "
        f"{summary.missing_size_count} files with no size; "
        f"query took {elapsed:.3f} seconds"
    )

    per_key_entry = {
        "uuid": uuid,
        "key": ORIGINAL_NETCDF_KEY,
        "format": output_format,
        "estimated_uncompressed_bytes": summary.total_size,
        "estimated_output_bytes": summary.total_size,
        "notes": notes,
        "file_count": summary.file_count,
        "missing_size_count": summary.missing_size_count,
    }

    return {
        "uuid": uuid,
        "keys": [ORIGINAL_NETCDF_KEY],
        "format": output_format,
        "estimated_uncompressed_bytes": summary.total_size,
        "estimated_output_bytes": summary.total_size,
        "notes": notes,
        "per_key": [per_key_entry],
    }
