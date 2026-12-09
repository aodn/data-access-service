"""find_data_index_files on local tables shaped like the data-index S3 Tables."""

import duckdb
import pandas as pd
import pytest

from data_access_service.config.config import Config
from data_access_service.core.duckdbclients.dataindexclients import (
    DataIndexDuckDBClient,
)
from data_access_service.core import data_index
from data_access_service.core.data_index_files import (
    find_data_index_files,
    list_data_index_coverage,
    summarise_data_index_files,
    _prefix_bounds,
)
from data_access_service.core.descriptor import Coordinate, TimeRange
from data_access_service.models.bounding_box import BoundingBox
from data_access_service.models.data_index_types import DataIndexSizeSummary

UUID = "uuid-1"
START = pd.Timestamp("2020-01-10", tz="UTC")
END = pd.Timestamp("2020-01-20 23:59:59.999999999", tz="UTC")
# Covers the default file area (lat -40..-30, lon 140..150) in part.
AREA = [BoundingBox(min_lon=145, min_lat=-35, max_lon=155, max_lat=-25)]


@pytest.fixture
def client():
    cfg = Config.get_config().get_data_index_config()
    with DataIndexDuckDBClient() as c:
        # Under IntTestConfig the client does not attach the S3 Tables, so
        # local tables take their names.
        c.execute(f"ATTACH ':memory:' AS {cfg.catalog_name}")
        c.execute(f"CREATE SCHEMA {cfg.catalog_name}.{cfg.namespace}")
        c.execute(f"CREATE SCHEMA {cfg.catalog_name}.{cfg.s3_metadata_namespace}")
        c.execute(
            f"""CREATE TABLE {c.qualified_table} (
                metadata_uuid VARCHAR, bucket VARCHAR, key VARCHAR,
                version_id VARCHAR, format VARCHAR,
                time_coverage_start VARCHAR, time_coverage_end VARCHAR,
                geospatial_lat_min DOUBLE, geospatial_lat_max DOUBLE,
                geospatial_lon_min DOUBLE, geospatial_lon_max DOUBLE)"""
        )
        c.execute(
            f"""CREATE TABLE {cfg.catalog_name}.{cfg.namespace}.live_v3 AS
                SELECT *, NULL::BIGINT AS size FROM {c.qualified_table}"""
        )
        c.execute(
            f"""CREATE TABLE {c.qualified_s3_metadata_table} (
                bucket VARCHAR, key VARCHAR, version_id VARCHAR, size BIGINT)"""
        )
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


def _keys(files):
    return [f.key for f in files]


def test_picks_files_that_overlap_time_and_area(client):
    _insert(client, "inside.nc")
    _insert(
        client, "before.nc", start="2019-01-01T00:00:00Z", end="2019-12-31T00:00:00Z"
    )
    _insert(
        client, "after.nc", start="2020-02-01T00:00:00Z", end="2020-03-01T00:00:00Z"
    )
    _insert(client, "outside_area.nc", lon=(10.0, 20.0))
    _insert(client, "other_uuid.nc", uuid="uuid-2")
    _insert(client, "not_netcdf.csv", file_format="csv")

    files = find_data_index_files(client, UUID, START, END, AREA)

    assert _keys(files) == ["inside.nc"]
    assert files[0].bucket == "imos-data"
    assert files[0].time_coverage_start == pd.Timestamp("2020-01-01", tz="UTC")


def test_reads_every_parseable_time_format(client):
    _insert(client, "iso.nc", start="2020-01-15T00:00:00Z", end="2020-01-16T00:00:00Z")
    _insert(client, "compact.nc", start="20200115T000000Z", end="20200116T000000Z")
    _insert(client, "space.nc", start="2020-01-15 01:00:00+00:00", end="2020-01-16")

    files = find_data_index_files(client, UUID, START, END, AREA)

    assert _keys(files) == ["compact.nc", "iso.nc", "space.nc"]


def test_file_stored_in_0_360_matches_request_in_minus_180_180(client):
    # lon 200..250 is -160..-110
    _insert(client, "lon_0_360.nc", lon=(200.0, 250.0))
    area = [BoundingBox(min_lon=-150, min_lat=-35, max_lon=-140, max_lat=-25)]

    files = find_data_index_files(client, UUID, START, END, area)

    assert _keys(files) == ["lon_0_360.nc"]


def test_any_of_several_areas(client):
    _insert(client, "east.nc")
    _insert(client, "west.nc", lon=(10.0, 20.0))
    _insert(client, "neither.nc", lon=(60.0, 70.0))
    areas = AREA + [BoundingBox(min_lon=15, min_lat=-35, max_lon=25, max_lat=-25)]

    files = find_data_index_files(client, UUID, START, END, areas)

    assert _keys(files) == ["east.nc", "west.nc"]


def test_files_without_bbox_skip_the_area_filter(client):
    _insert(client, "inside.nc")
    _insert(client, "outside_area.nc", lon=(10.0, 20.0))
    _insert(client, "no_bbox.nc", lat=(None, None), lon=(None, None))

    files = find_data_index_files(client, UUID, START, END, AREA)

    # Like GHRSST L3: no bbox, so the area cannot rule the file out.
    assert _keys(files) == ["inside.nc", "no_bbox.nc"]


def test_files_without_time_skip_the_time_filter(client):
    _insert(client, "inside.nc")
    _insert(
        client, "before.nc", start="2019-01-01T00:00:00Z", end="2019-12-31T00:00:00Z"
    )
    _insert(client, "no_time.nc", start=None, end=None)
    # Days since some epoch: cannot be parsed safely, so no time either.
    _insert(client, "number_time.nc", start="23456.789", end="23457.789")

    files = find_data_index_files(client, UUID, START, END, AREA)

    # Like Argo: no time, so the time range cannot rule the file out.
    assert _keys(files) == ["inside.nc", "no_time.nc", "number_time.nc"]
    assert files[1].time_coverage_start is None


def test_no_filter_lists_every_file(client):
    _insert(client, "inside.nc")
    _insert(client, "old.nc", start="1944-01-01T00:00:00Z", end="1950-01-01T00:00:00Z")
    _insert(
        client,
        "no_time_no_bbox.nc",
        start=None,
        end=None,
        lat=(None, None),
        lon=(None, None),
    )

    assert _keys(find_data_index_files(client, UUID)) == [
        "inside.nc",
        "no_time_no_bbox.nc",
        "old.nc",
    ]


def test_open_time_bound_only_filters_the_given_side(client):
    _insert(
        client, "before.nc", start="2019-01-01T00:00:00Z", end="2019-12-31T00:00:00Z"
    )
    _insert(client, "inside.nc")

    assert _keys(find_data_index_files(client, UUID, start=START)) == ["inside.nc"]
    assert _keys(find_data_index_files(client, UUID, end=END)) == [
        "before.nc",
        "inside.nc",
    ]


def test_leaves_out_old_versions_and_deleted_files(client):
    # The mapping table keeps them; the live inventory does not.
    _insert(client, "updated.nc", version="v1", live=False, size=125)
    _insert(client, "updated.nc", version="v2", size=250)
    _insert(client, "deleted.nc", live=False, size=500)

    files = find_data_index_files(client, UUID, START, END, AREA)

    # One row per current file, so no link twice.
    assert _keys(files) == ["updated.nc"]
    assert files[0].size == 250


def test_lists_uuids_with_netcdf_files(client):
    _insert(client, "a1.nc")
    _insert(client, "a2.nc")
    _insert(client, "b.csv", uuid="uuid-2", file_format="csv")
    _insert(client, "c.nc", uuid="uuid-3")

    assert set(list_data_index_coverage(client)) == {UUID, "uuid-3"}


def test_time_coverage_is_the_earliest_and_latest_day(client):
    _insert(client, "a.nc", start="2020-01-01T00:00:00Z", end="2020-01-31T00:00:00Z")
    _insert(client, "compact.nc", start="20190601T000000Z", end="20190701T000000Z")
    # 23:00 at -05:00 is the next day in UTC.
    _insert(client, "offset.nc", start="2020-02-01", end="2020-03-01T23:00:00-05:00")
    # Files with no time, or time that can't be parsed, don't count.
    _insert(client, "no_time.nc", start=None, end=None)
    _insert(client, "number_time.nc", start="23456.789", end="23457.789")

    coverage = list_data_index_coverage(client)[UUID]

    assert coverage.time == TimeRange(20190601, 20200302)


def test_time_coverage_uses_one_side_when_the_other_is_missing(client):
    _insert(client, "start_only.nc", start="2021-05-05T00:00:00Z", end=None)

    coverage = list_data_index_coverage(client)[UUID]

    assert coverage.time == TimeRange(20210505, 20210505)


def test_area_coverage_uses_only_files_with_a_full_box(client):
    _insert(client, "a.nc", lat=(-40.0, -30.0), lon=(140.0, 150.0))
    _insert(client, "b.nc", lat=(-20.0, -10.0), lon=(110.0, 120.0))
    # The download filter skips a box with any missing value, so it doesn't count.
    _insert(client, "half_box.nc", lat=(-80.0, 80.0), lon=(None, 170.0))
    _insert(client, "no_box.nc", lat=(None, None), lon=(None, None))

    coverage = list_data_index_coverage(client)[UUID]

    assert coverage.lat == Coordinate(-40.0, -10.0)
    assert coverage.lng == Coordinate(110.0, 150.0)


def test_no_time_and_no_box_is_none(client):
    # Like Argo BGC: files, but no time and no box.
    _insert(client, "a.nc", start=None, end=None, lat=(None, None), lon=(None, None))
    _insert(client, "b.nc", start="bad", end="bad", lat=(-40.0, None))

    coverage = list_data_index_coverage(client)[UUID]

    assert coverage.time is None
    assert coverage.lat is None
    assert coverage.lng is None


def test_coverage_is_read_from_memory_after_the_load(client, monkeypatch):
    monkeypatch.setattr(data_index, "_get_client", lambda: client)
    monkeypatch.setattr(data_index, "_data_index_properties", None)
    _insert(client, "a.nc")

    # Not loaded yet: None, with no S3 read on the request path.
    assert data_index.get_data_index_properties(UUID) is None

    data_index.load_data_index_coverage()

    assert data_index.get_data_index_properties(UUID).time == TimeRange(
        20200101, 20200131
    )
    assert data_index.get_data_index_properties("unknown") is None


def _memory_limit(con):
    return con.execute("SELECT current_setting('memory_limit')").fetchone()[0]


def test_memory_limit_comes_from_the_config_unless_given():
    cfg = Config.get_config().get_data_index_config()
    # A plain connection shows each limit in DuckDB's own format (e.g. "1.8 GiB").
    with duckdb.connect(config={"memory_limit": cfg.memory_limit}) as plain:
        server_limit = _memory_limit(plain)
    with duckdb.connect(config={"memory_limit": cfg.batch_memory_limit}) as plain:
        batch_limit = _memory_limit(plain)

    with DataIndexDuckDBClient() as c:
        assert _memory_limit(c) == server_limit
    with DataIndexDuckDBClient(memory_limit=cfg.batch_memory_limit) as c:
        assert _memory_limit(c) == batch_limit
    assert server_limit != batch_limit


def test_find_returns_mapping_file_sizes(client):
    _insert(client, "a.nc", size=100)
    _insert(client, "b.nc", size=250)
    _insert(client, "c.nc", size=None)

    files = find_data_index_files(client, UUID, START, END, AREA)

    assert len(files) == 3
    assert files[0].size == 100
    assert files[1].size == 250
    assert files[2].size is None


def test_summary_matches_find_results(client):
    _insert(client, "a.nc", size=100)
    _insert(client, "b.nc", size=250)
    _insert(client, "c.nc", size=None)
    _insert(
        client, "before.nc", start="2019-01-01T00:00:00Z", end="2019-12-31T00:00:00Z"
    )
    _insert(client, "outside_area.nc", lon=(10.0, 20.0), size=500)
    _insert(client, "other_uuid.nc", uuid="uuid-2", size=1000)
    _insert(client, "not_netcdf.csv", file_format="csv", size=50)
    _insert(client, "no_time.nc", start=None, end=None, size=75)
    _insert(client, "no_bbox.nc", lat=(None, None), lon=(None, None), size=80)
    _insert(client, "deleted.nc", live=False, size=999)

    # Test with no filters
    files_all = find_data_index_files(client, UUID)
    summary_all = summarise_data_index_files(client, UUID)
    assert summary_all.file_count == len(files_all)
    assert summary_all.total_size == sum(
        f.size for f in files_all if f.size is not None
    )
    assert summary_all.missing_size_count == sum(1 for f in files_all if f.size is None)

    # Test with start, end, and area filters
    files_filtered = find_data_index_files(client, UUID, START, END, AREA)
    summary_filtered = summarise_data_index_files(client, UUID, START, END, AREA)
    assert summary_filtered.file_count == len(files_filtered)
    assert summary_filtered.total_size == sum(
        f.size for f in files_filtered if f.size is not None
    )
    assert summary_filtered.missing_size_count == sum(
        1 for f in files_filtered if f.size is None
    )

    # Test with start only
    files_start = find_data_index_files(client, UUID, start=START)
    summary_start = summarise_data_index_files(client, UUID, start=START)
    assert summary_start.file_count == len(files_start)
    assert summary_start.total_size == sum(
        f.size for f in files_start if f.size is not None
    )

    # Test with end only
    files_end = find_data_index_files(client, UUID, end=END)
    summary_end = summarise_data_index_files(client, UUID, end=END)
    assert summary_end.file_count == len(files_end)
    assert summary_end.total_size == sum(
        f.size for f in files_end if f.size is not None
    )

    # Test with area that matches nothing
    no_match_area = [BoundingBox(min_lon=200, min_lat=70, max_lon=210, max_lat=80)]
    files_no_match = find_data_index_files(client, UUID, bboxes=no_match_area)
    summary_no_match = summarise_data_index_files(client, UUID, bboxes=no_match_area)
    assert summary_no_match.file_count == len(files_no_match)
    assert summary_no_match.total_size == sum(
        f.size for f in files_no_match if f.size is not None
    )


def test_summary_empty_selection(client):
    _insert(client, "a.nc")

    summary = summarise_data_index_files(client, "unknown-uuid")

    assert summary == DataIndexSizeSummary(0, 0, 0)


def test_summary_missing_size_counts_in_file_count_but_not_total(client):
    _insert(client, "a.nc", size=100)
    _insert(client, "b.nc", size=None)

    summary = summarise_data_index_files(client, UUID)

    assert summary.file_count == 2
    assert summary.total_size == 100
    assert summary.missing_size_count == 1


def test_key_prefix_filters_inventory_read(client):
    _insert(client, "IMOS/Argo/file1.nc", size=100)
    _insert(client, "IMOS/Argo/file2.nc", size=200)
    _insert(client, "IMOS/ANMN/file3.nc", size=300)
    _insert(client, "IMOS/Argo0x.nc", size=400)  # Just past the range

    summary_argo = summarise_data_index_files(client, UUID, key_prefix="IMOS/Argo/")
    summary_anmn = summarise_data_index_files(client, UUID, key_prefix="IMOS/ANMN/")

    assert summary_argo.file_count == 2
    assert summary_argo.total_size == 300
    assert summary_anmn.file_count == 1
    assert summary_anmn.total_size == 300


def test_prefix_bounds():
    assert _prefix_bounds("IMOS/Argo/") == ("IMOS/Argo/", "IMOS/Argo0")
    assert _prefix_bounds("test") == ("test", "tesu")

    with pytest.raises(ValueError):
        _prefix_bounds("")
