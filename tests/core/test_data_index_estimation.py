"""Tests for data_index_estimation module."""

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from data_access_service import API, server
from data_access_service.core.routes.auth import api_key_auth
from data_access_service.config.config import Config
from data_access_service.core import data_index
from data_access_service.core import api as core_api
from data_access_service.core.duckdbclients.dataindexclients import (
    DataIndexDuckDBClient,
)
from data_access_service.core.data_index_estimation import estimate_original_netcdfs
from data_access_service.core.data_index_files import (
    ORIGINAL_NETCDF_KEY,
    data_index_time_window,
    find_data_index_files,
)
from data_access_service.core.constants import NON_SPECIFIED
from data_access_service.utils.cancellation import Cancellation, ClientGoneError
from data_access_service.utils.subset_request_resolver import resolve_bboxes

UUID = "uuid-1"
UNKNOWN_UUID = "uuid-99"
START_STR = "2020-01-10"
END_STR = "2020-01-20"
START = pd.Timestamp(START_STR, tz="UTC")
END = pd.Timestamp("2020-01-20 23:59:59.999999999", tz="UTC")
# GeoJSON MultiPolygon covering part of the default file area
MULTI_POLYGON = '{"type":"MultiPolygon","coordinates":[[[[145,-35],[155,-35],[155,-25],[145,-25],[145,-35]]]]}'


@pytest.fixture
def client(monkeypatch):
    """In-memory DuckDB client with data-index tables."""
    cfg = Config.get_config().get_data_index_config()
    with DataIndexDuckDBClient() as c:
        # Under IntTestConfig the client does not attach the S3 Tables, so
        # local tables take their names.
        c.execute(f"ATTACH ':memory:' AS {cfg.catalog_name}")
        c.execute(f"CREATE SCHEMA {cfg.catalog_name}.{cfg.namespace}")
        c.execute(f"CREATE SCHEMA {cfg.catalog_name}.{cfg.s3_metadata_namespace}")
        c.execute(
            f"""CREATE TABLE {cfg.catalog_name}.{cfg.namespace}.live_v3 (
                metadata_uuid VARCHAR, bucket VARCHAR, key VARCHAR,
                version_id VARCHAR, format VARCHAR,
                time_coverage_start VARCHAR, time_coverage_end VARCHAR,
                geospatial_lat_min DOUBLE, geospatial_lat_max DOUBLE,
                geospatial_lon_min DOUBLE, geospatial_lon_max DOUBLE,
                size BIGINT)"""
        )
        c.execute(
            f"""CREATE TABLE {c.qualified_s3_metadata_table} (
                bucket VARCHAR, key VARCHAR, version_id VARCHAR, size BIGINT)"""
        )
        c.execute(
            f"""CREATE TABLE {c.qualified_table} AS
                SELECT * EXCLUDE (size) FROM {c.qualified_original_files_table}"""
        )
        monkeypatch.setattr(data_index, "_get_client", lambda: c)
        monkeypatch.setattr(data_index, "_data_index_properties", None)
        yield c


def _insert(
    client,
    key,
    start="2020-01-01T00:00:00Z",
    end="2020-01-31T00:00:00Z",
    lat=(-40.0, -30.0),
    lon=(140.0, 150.0),
    uuid=UUID,
    file_format="nc",
    version="v1",
    live=True,
    size=100,
):
    """Add a file to the mapping table, and to the live inventory when ``live``."""
    mapping_row = [uuid, "imos-data", key, version, file_format, start, end, *lat, *lon]
    client.execute(
        f"INSERT INTO {client.qualified_table}"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        mapping_row,
    )
    client.execute(
        f"INSERT INTO {client.qualified_original_files_table}"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [*mapping_row, size],
    )
    if live:
        # Inventory sizes differ from mapping sizes, including for NULL mapping sizes.
        client.execute(
            f"INSERT INTO {client.qualified_s3_metadata_table} VALUES (?, ?, ?, ?)",
            ["imos-data", key, version, 20_000],
        )


def test_estimate_matches_find_no_filter(client):
    """Estimate file count and bytes match find_data_index_files with no filter."""
    _insert(client, "file1.nc", size=1000)
    _insert(client, "file2.nc", size=2000)
    _insert(client, "file3.nc", size=3000)
    data_index.load_data_index_coverage()

    result = estimate_original_netcdfs(
        UUID, NON_SPECIFIED, NON_SPECIFIED, None, "netcdf"
    )

    files = find_data_index_files(client, UUID, None, None, None)

    assert result is not None
    assert result["uuid"] == UUID
    assert result["keys"] == [ORIGINAL_NETCDF_KEY]
    assert result["format"] == "netcdf"
    assert result["estimated_uncompressed_bytes"] == 6000
    assert result["estimated_output_bytes"] == 6000
    assert len(result["per_key"]) == 1
    assert result["per_key"][0]["file_count"] == 3
    assert result["per_key"][0]["file_count"] == len(files)
    assert result["per_key"][0]["estimated_uncompressed_bytes"] == sum(
        f.size for f in files
    )
    assert "0 files with no size" in result["notes"]


def test_estimate_matches_find_with_dates_and_polygon(client):
    """Estimate matches find_data_index_files with date and spatial filters."""
    # Insert files: one inside, one before, one after, one outside area
    _insert(client, "inside.nc", size=1000)
    _insert(
        client,
        "before.nc",
        start="2019-01-01T00:00:00Z",
        end="2019-12-31T00:00:00Z",
        size=2000,
    )
    _insert(
        client,
        "after.nc",
        start="2020-02-01T00:00:00Z",
        end="2020-03-01T00:00:00Z",
        size=3000,
    )
    _insert(client, "outside_area.nc", lon=(10.0, 20.0), size=4000)
    data_index.load_data_index_coverage()

    result = estimate_original_netcdfs(
        UUID, START_STR, END_STR, MULTI_POLYGON, "netcdf"
    )

    # Compare with find_data_index_files using the same logic
    start, end = data_index_time_window(START_STR, END_STR)
    bboxes = resolve_bboxes(MULTI_POLYGON)
    files = find_data_index_files(client, UUID, start, end, bboxes)

    assert result is not None
    assert result["per_key"][0]["file_count"] == len(files)
    assert result["per_key"][0]["estimated_uncompressed_bytes"] == sum(
        f.size for f in files
    )
    # Should only match inside.nc
    assert result["per_key"][0]["file_count"] == 1
    assert result["estimated_uncompressed_bytes"] == 1000


def test_estimates_use_startup_cache_until_reloaded(client):
    _insert(client, "inside.nc", size=1000)
    _insert(client, "inside_missing_size.nc", size=None)
    _insert(client, "outside_area.nc", lon=(10.0, 20.0), size=4000)
    _insert(
        client,
        "outside_dates.nc",
        start="2020-02-01T00:00:00Z",
        end="2020-03-01T00:00:00Z",
        size=2000,
    )
    data_index.load_data_index_coverage()

    client.execute(
        f"UPDATE {client.qualified_original_files_table} SET size = ? WHERE key = ?",
        [8000, "inside.nc"],
    )
    client.execute(
        f"DELETE FROM {client.qualified_s3_metadata_table} WHERE key = ?",
        ["outside_area.nc"],
    )

    unfiltered = estimate_original_netcdfs(
        UUID, NON_SPECIFIED, NON_SPECIFIED, None, "netcdf"
    )
    assert unfiltered["estimated_output_bytes"] == 7000
    assert unfiltered["per_key"][0]["file_count"] == 4

    filtered = estimate_original_netcdfs(
        UUID, START_STR, END_STR, MULTI_POLYGON, "netcdf"
    )
    assert filtered["estimated_output_bytes"] == 1000
    assert filtered["per_key"][0]["file_count"] == 2
    assert filtered["per_key"][0]["missing_size_count"] == 1

    data_index.load_data_index_coverage()
    cfg = Config.get_config().get_data_index_config()
    client.execute(f"DETACH {cfg.catalog_name}")

    reloaded = estimate_original_netcdfs(UUID, START_STR, END_STR, None, "netcdf")
    assert reloaded["estimated_output_bytes"] == 8000
    assert reloaded["per_key"][0]["file_count"] == 2
    assert reloaded["per_key"][0]["missing_size_count"] == 1


def test_non_specified_dates_keep_old_files(client):
    """NON_SPECIFIED dates keep a file with old time coverage (e.g. 1944)."""
    _insert(
        client,
        "nrs_1944.nc",
        start="1944-01-01T00:00:00Z",
        end="1945-01-01T00:00:00Z",
        size=5000,
    )
    _insert(client, "recent.nc", size=1000)
    data_index.load_data_index_coverage()

    # With NON_SPECIFIED, both sides are open
    result = estimate_original_netcdfs(
        UUID, NON_SPECIFIED, NON_SPECIFIED, None, "netcdf"
    )

    assert result is not None
    assert result["per_key"][0]["file_count"] == 2
    assert result["estimated_uncompressed_bytes"] == 6000


def test_unknown_uuid_returns_none(client):
    """Unknown uuid returns None."""
    _insert(client, "file.nc", size=1000)
    data_index.load_data_index_coverage()

    result = estimate_original_netcdfs(
        UNKNOWN_UUID, NON_SPECIFIED, NON_SPECIFIED, None, "netcdf"
    )

    assert result is None


def test_non_netcdf_format_raises_valueerror(client):
    """output_format != 'netcdf' raises ValueError."""
    _insert(client, "file.nc", size=1000)
    data_index.load_data_index_coverage()

    with pytest.raises(ValueError) as exc_info:
        estimate_original_netcdfs(UUID, NON_SPECIFIED, NON_SPECIFIED, None, "csv")

    assert "only netcdf" in str(exc_info.value).lower()
    assert "original_netcdfs" in str(exc_info.value)


def test_result_has_top_level_and_per_key_fields(client):
    """Result has top-level estimated_output_bytes and per_key extras."""
    _insert(client, "file1.nc", size=1000)
    _insert(client, "file2.nc", size=None)  # missing size
    data_index.load_data_index_coverage()

    result = estimate_original_netcdfs(
        UUID, NON_SPECIFIED, NON_SPECIFIED, None, "netcdf"
    )

    assert result is not None
    # Top-level fields
    assert "uuid" in result
    assert "keys" in result
    assert "format" in result
    assert "estimated_uncompressed_bytes" in result
    assert "estimated_output_bytes" in result
    assert "notes" in result
    assert "per_key" in result

    # Per-key extras
    per_key = result["per_key"][0]
    assert "file_count" in per_key
    assert "missing_size_count" in per_key
    assert per_key["file_count"] == 2
    assert per_key["missing_size_count"] == 1
    assert "1 files with no size" in result["notes"]


def test_cancelled_cancellation_raises_client_gone_error(client):
    """A cancelled Cancellation raises ClientGoneError before querying."""
    _insert(client, "file.nc", size=1000)
    data_index.load_data_index_coverage()

    cancellation = Cancellation()
    cancellation.cancel()

    with pytest.raises(ClientGoneError):
        estimate_original_netcdfs(
            UUID, NON_SPECIFIED, NON_SPECIFIED, None, "netcdf", cancellation
        )


# Tests for data_index_time_window


def test_time_window_both_non_specified():
    """Both NON_SPECIFIED -> (None, None)."""
    start, end = data_index_time_window(NON_SPECIFIED, NON_SPECIFIED)
    assert start is None
    assert end is None


def test_time_window_one_side_open():
    """One side NON_SPECIFIED -> None on that side."""
    start, end = data_index_time_window(START_STR, NON_SPECIFIED)
    assert start == START
    assert end is None

    start, end = data_index_time_window(NON_SPECIFIED, END_STR)
    assert start is None
    assert end == END


def test_time_window_both_given():
    """Both given -> UTC-aware start and end-of-day bounds."""
    start, end = data_index_time_window(START_STR, END_STR)

    assert start == START
    assert end == END
    assert start.tz is not None
    assert end.tz is not None


# Test API dispatch


def test_api_estimate_uses_mapping_sizes_for_current_original_netcdfs(
    client, monkeypatch
):
    _insert(client, "file.nc", version="v1", live=False, size=3000)
    _insert(client, "file.nc", version="v2", size=1000)
    _insert(client, "unknown_size.nc", size=None)
    data_index.load_data_index_coverage()

    def mock_resolve(*args, **kwargs):
        raise AssertionError("resolve_subset_request should not be called")

    monkeypatch.setattr(core_api, "resolve_subset_request", mock_resolve)

    api = API()
    result = api.estimate_datasets_size(
        UUID, keys=[ORIGINAL_NETCDF_KEY], output_format="netcdf"
    )

    assert result is not None
    assert result["keys"] == [ORIGINAL_NETCDF_KEY]
    assert result["estimated_uncompressed_bytes"] == 1000
    assert result["estimated_output_bytes"] == 1000
    assert result["per_key"][0]["file_count"] == 2
    assert result["per_key"][0]["missing_size_count"] == 1


def test_estimate_sse_distinguishes_unavailable_from_missing(client, monkeypatch):
    api = API()
    monkeypatch.setattr(api, "get_api_status", lambda: True)
    monkeypatch.setattr(server.app.state, "api_instance", api, raising=False)
    monkeypatch.setitem(
        server.app.dependency_overrides, api_key_auth, lambda: "testing"
    )
    http = TestClient(server.app)

    def estimate():
        response = http.post(
            f"{Config.BASE_URL}/data/{UUID}/estimate_size",
            json={"key": ORIGINAL_NETCDF_KEY},
        )
        assert response.status_code == 200
        assert "event: error" in response.text
        return response.text

    assert "The data-index snapshot is unavailable." in estimate()
    data_index.load_data_index_coverage()
    assert "404: No matching keys" in estimate()
