from types import SimpleNamespace
import json
from unittest.mock import AsyncMock, patch

import numpy as np
import pandas as pd
import pytest
import xarray as xr

import data_access_service.tiler.services.product.registry as registry
from data_access_service.tiler.services.product.product import (
    CoastalFill,
    DataTileConfig,
    Product,
)
from data_access_service.tiler.services.rendering.data_tiles import (
    EMPTY_RANGE,
    _var_range,
)
from data_access_service.tiler.services.store.sparse_grid import SparseSlice
from tests.tiler.sparse_helpers import sparse_of


def test_get_products_coastal_fill_null_when_absent(client, monkeypatch):
    monkeypatch.setitem(
        registry.PRODUCTS,
        "sparse",
        Product(
            id="sparse",
            store="x",
            variable="GSLA",
            data_tile=DataTileConfig(coastal_fill=CoastalFill(max_dist_px=4)),
        ),
    )
    monkeypatch.setitem(
        registry.PRODUCTS,
        "plain",
        Product(id="plain", store="y", variable="V"),
    )

    r = client.get("/api/v1/das/tiler/data_tiles/products")
    assert r.status_code == 200
    by_id = {p["id"]: p for p in r.json()}
    assert by_id["sparse"]["data_tile"]["coastal_fill"] == {"max_dist_px": 4}
    assert by_id["plain"]["data_tile"]["coastal_fill"] is None


def test_get_products_reflects_effective_state(client, monkeypatch):
    """GET /products is built from live Product state, so it shows each
    product's resolved configuration — including defaults nothing in config
    spelled out explicitly."""
    monkeypatch.setitem(
        registry.PRODUCTS,
        "currents",
        Product(
            id="model_sea_level_anomaly_gridded_realtime:ucur+vcur",
            store="z",
            variable=["UCUR", "VCUR"],
        ),
    )

    r = client.get("/api/v1/das/tiler/data_tiles/products")
    assert r.status_code == 200
    by_id = {p["id"]: p for p in r.json()}
    p = by_id["model_sea_level_anomaly_gridded_realtime:ucur+vcur"]
    assert p["data_tile"]["chunk_px"] == [240, 192]
    assert p["data_tile"]["padding"] == 1
    # ocean_masked here is the Product's own default (False). In production the
    # real currents product gets True from the dataset override in
    # the gridded_variables config; this instance was constructed directly.
    assert p["ocean_masked"] is False


def test_list_products_metadata_uuid_null_when_absent(client, monkeypatch):
    """Derived products always carry the uuid they were discovered under, but
    the field stays optional on Product, so /products must still serialize the
    absent case as null rather than omitting it."""
    monkeypatch.setitem(
        registry.PRODUCTS,
        "linked",
        Product(
            id="linked",
            store="x",
            variable="GSLA",
            metadata_uuid="uuid-123",
        ),
    )
    monkeypatch.setitem(
        registry.PRODUCTS,
        "plain",
        Product(id="plain", store="y", variable="V"),
    )

    r = client.get("/api/v1/das/tiler/data_tiles/products")
    assert r.status_code == 200
    by_id = {p["id"]: p for p in r.json()}
    assert by_id["linked"]["metadata_uuid"] == "uuid-123"
    assert by_id["plain"]["metadata_uuid"] is None


def test_list_products_categorical_flag(client, monkeypatch):
    """categorical comes from the variable's flag_values in the store
    metadata; a pair is never categorical; an unloaded store gives null."""
    from types import SimpleNamespace

    import data_access_service.core.tiler_routes.products as products_route

    metas = {
        "cat_store": SimpleNamespace(
            variables={"mcs": SimpleNamespace(attrs={"flag_values": [0, 1, 2]})}
        ),
        "cont_store": SimpleNamespace(
            variables={"sst": SimpleNamespace(attrs={"units": "K"})}
        ),
    }
    monkeypatch.setattr(products_route, "get_loaded_store_metadata", metas.get)
    for pid, store, var in [
        ("cat", "cat_store", "mcs"),
        ("cont", "cont_store", "sst"),
        ("pair", "cont_store", ["U", "V"]),
        ("missing", "gone_store", "sst"),
    ]:
        monkeypatch.setitem(
            registry.PRODUCTS, pid, Product(id=pid, store=store, variable=var)
        )

    r = client.get("/api/v1/das/tiler/data_tiles/products")
    assert r.status_code == 200
    by_id = {p["id"]: p for p in r.json()}
    assert by_id["cat"]["categorical"] is True
    assert by_id["cont"]["categorical"] is False
    assert by_id["pair"]["categorical"] is False
    assert by_id["missing"]["categorical"] is None


_FAKE_PRODUCTS = {
    "product_a": Product(id="product_a", store="a", variable="VAR"),
}

_LOD_GRIDS = {1: (1, 1)}


def _make_ds() -> xr.Dataset:
    lat = np.linspace(-40, -30, 8)
    lon = np.linspace(140, 150, 8)
    return xr.Dataset(
        {
            "GSLA": xr.DataArray(
                np.random.rand(8, 8),
                dims=["lat", "lon"],
                coords={"lat": lat, "lon": lon},
            )
        }
    )


def _make_sparse(ds: xr.Dataset | None = None) -> SparseSlice:
    """``ds`` (default ``_make_ds()``) as the CSR slice point/manifest read."""
    return sparse_of(_make_ds() if ds is None else ds)


# --- /{product}/{z}/{x}/{y}.png?date=... ---


def test_tile_unknown_product(client):
    response = client.get(
        "/api/v1/das/tiler/data_tiles/nonexistent/1/0/0.png?date=2024-01-01T00:00:00Z"
    )
    assert response.status_code == 404


def test_tile_bad_lod(client):
    with (
        patch(
            "data_access_service.core.tiler_routes.data_tiles.get_lod_grids",
            return_value=_LOD_GRIDS,
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.load_slice",
            return_value=sparse_of(_make_ds()),
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/99/0/0.png?date=2024-01-01T00:00:00Z"
        )
    assert response.status_code == 404


def test_tile_out_of_bounds(client):
    with (
        patch(
            "data_access_service.core.tiler_routes.data_tiles.get_lod_grids",
            return_value=_LOD_GRIDS,
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.load_slice",
            return_value=sparse_of(_make_ds()),
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/1/5/5.png?date=2024-01-01T00:00:00Z"
        )
    assert response.status_code == 404


def test_tile_missing_date(client):
    def _lod_grids_with_update(product):
        product.data_tile.lod_grids.update(_LOD_GRIDS)
        return _LOD_GRIDS

    with (
        patch(
            "data_access_service.core.tiler_routes.data_tiles.get_lod_grids",
            side_effect=_lod_grids_with_update,
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.load_slice",
            side_effect=FileNotFoundError("No data"),
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/1/0/0.png?date=9999-01-01T00:00:00Z"
        )
    assert response.status_code == 404


def test_tile_missing_store(client):
    # get_lod_grids reads the store's sidecar directly (get_store_metadata) before
    # load_slice_or_404 ever runs, so a missing store must still surface as a
    # 404 via the app-level FileNotFoundError handler, not an unhandled 500.
    with patch(
        "data_access_service.core.tiler_routes.data_tiles.get_lod_grids",
        side_effect=FileNotFoundError(
            "No such file or directory: 's3://bucket/missing.zarr'"
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/1/0/0.png?date=2024-01-01T00:00:00Z"
        )
    assert response.status_code == 404
    assert "missing" in response.json()["detail"]


def test_tile_store_failed_to_load_is_404(client):
    """A product stays registered even when its store failed to open; the
    request-time guard is what turns that into a 404, before get_lod_grids
    or load_slice ever run."""
    with (
        patch(
            "data_access_service.core.tiler_routes.shared.is_store_available",
            return_value=False,
        ),
        patch("data_access_service.core.tiler_routes.data_tiles.get_lod_grids") as m,
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/2024-01-01/1/0/0.png"
        )
        m.assert_not_called()
    assert response.status_code == 404


def test_tile_bad_date_is_404_before_lod_grids(client, resolve_timestamp_mock):
    """A date absent from the store's time index must 404 via the request-time
    guard, before get_lod_grids or load_slice ever run."""
    resolve_timestamp_mock.return_value = None
    with patch("data_access_service.core.tiler_routes.data_tiles.get_lod_grids") as m:
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/1/0/0.png?date=9999-01-01T00:00:00Z"
        )
        m.assert_not_called()
    assert response.status_code == 404


def test_tile_ok(client):
    with (
        patch(
            "data_access_service.core.tiler_routes.data_tiles.get_lod_grids",
            return_value=_LOD_GRIDS,
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.load_slice",
            return_value=sparse_of(_make_ds()),
        ),
        patch(
            "data_access_service.core.tiler_routes.data_tiles.render_tile",
            return_value=b"\x89PNG\r\n\x1a\n",
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/1/0/0.png?date=2024-01-01T00:00:00Z"
        )
    assert response.status_code == 200
    assert response.headers["content-type"] == "image/png"


def test_tile_cancelled_client_disconnect_short_circuits_to_499(client):
    """A client gone before the render is dispatched (still queued for a
    thread-pool slot) must 499 without ever invoking render_tile — see
    run_cancellable / issue #9195."""
    with (
        patch(
            "data_access_service.core.tiler_routes.data_tiles.get_lod_grids",
            return_value=_LOD_GRIDS,
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.load_slice",
            return_value=sparse_of(_make_ds()),
        ),
        patch(
            "data_access_service.core.tiler_routes.data_tiles.render_tile"
        ) as render_mock,
        patch(
            "starlette.requests.Request.is_disconnected",
            new=AsyncMock(return_value=True),
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/1/0/0.png?date=2024-01-01T00:00:00Z"
        )
        render_mock.assert_not_called()
    assert response.status_code == 499


# --- /{product}/manifest.json?date=... ---
#
# unknown product, missing date, missing store, client disconnect, and the
# happy path read the canned sidecar in test_data_tiles_with_s3.py.


def _all_nan(*variables: str) -> SparseSlice:
    ds = _make_ds()
    lat, lon = ds.lat, ds.lon
    return _make_sparse(
        xr.Dataset(
            {
                v: xr.DataArray(
                    np.full((8, 8), np.nan),
                    dims=["lat", "lon"],
                    coords={"lat": lat, "lon": lon},
                )
                for v in variables
            }
        )
    )


@pytest.mark.parametrize(
    "product_id, variables, ranges",
    [
        ("sea_level_anomaly", ["GSLA"], ["valueRange"]),
        ("ocean_current", ["UCUR", "VCUR"], ["uRange", "vRange"]),
    ],
)
def test_manifest_of_a_date_with_no_values(client, product_id, variables, ranges):
    """A variable with no values at a date (it happens: an all-NaN day of one
    variable of a store) used to 500 - its range came out as nulls. It reports
    the range its tiles are encoded with instead."""
    with (
        patch(
            "data_access_service.core.tiler_routes.products.get_lod_grids",
            return_value=_LOD_GRIDS,
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.load_slice",
            return_value=_all_nan(*variables),
        ),
    ):
        response = client.get(
            f"/api/v1/das/tiler/data_tiles/{product_id}/manifest.json"
            "?date=2024-01-01T00:00:00Z"
        )
    assert response.status_code == 200
    for name in ranges:
        assert response.json()[name] == list(EMPTY_RANGE)
    grid = _all_nan(variables[0]).grids[variables[0]]
    assert list(_var_range(grid)) == list(EMPTY_RANGE)


def test_manifest_categorical_flag_fields_pass_through(client):
    # The response schema must surface flagValues/flagMeanings; otherwise Pydantic
    # silently drops them as unknown keys.
    payload = {
        "bounds": {"lonMin": 110.0, "lonMax": 160.0, "latMin": -50.0, "latMax": -10.0},
        "valueRange": [0.0, 4.0],
        "flagValues": [0, 1, 2, 3, 4],
        "flagMeanings": ["none", "moderate", "strong", "severe", "extreme"],
        "lods": {
            "1": {
                "grid": [2, 2],
                "chunkPx": [256, 256],
                "storedPx": [258, 258],
                "padding": 1,
            }
        },
    }
    with (
        patch(
            "data_access_service.core.tiler_routes.products.get_lod_grids",
            return_value=_LOD_GRIDS,
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.load_slice",
            return_value=_make_sparse(),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.render_manifest",
            return_value=payload,
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/manifest.json?date=2024-01-01T00:00:00Z"
        )
    assert response.status_code == 200
    body = response.json()
    assert body["flagValues"] == [0, 1, 2, 3, 4]
    assert body["flagMeanings"] == ["none", "moderate", "strong", "severe", "extreme"]


# --- /{product}/point?date=... ---


def test_point_unknown_product(client):
    response = client.get(
        "/api/v1/das/tiler/data_tiles/nonexistent/point?date=2024-01-01T00:00:00Z&lat=-35&lon=145"
    )
    assert response.status_code == 404


def test_point_missing_date(client):
    with patch(
        "data_access_service.core.tiler_routes.shared.load_slice",
        side_effect=FileNotFoundError("No data"),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/point?date=9999-01-01T00:00:00Z&lat=-35&lon=145"
        )
    assert response.status_code == 404


def test_point_ok(client):
    with patch(
        "data_access_service.core.tiler_routes.shared.load_slice",
        return_value=_make_sparse(),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/point?date=2024-01-01T00:00:00Z&lat=-35&lon=145"
        )
    assert response.status_code == 200
    body = response.json()
    assert "lat" in body and "lon" in body and "variables" in body
    assert "GSLA" in body["variables"]


def test_point_returns_the_nearest_cell(client):
    ds = _make_ds()
    ds["GSLA"].values[2, 5] = np.nan
    with patch(
        "data_access_service.core.tiler_routes.shared.load_slice",
        return_value=_make_sparse(ds),
    ):
        ok = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/point"
            f"?date=2024-01-01T00:00:00Z&lat={ds.lat.values[3] + 0.1}"
            f"&lon={ds.lon.values[4] - 0.1}"
        )
        empty = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/point"
            f"?date=2024-01-01T00:00:00Z&lat={ds.lat.values[2]}&lon={ds.lon.values[5]}"
        )
    assert ok.status_code == 200
    body = ok.json()
    assert body["lat"] == float(ds.lat.values[3])
    assert body["lon"] == float(ds.lon.values[4])
    assert body["variables"]["GSLA"]["value"] == float(ds["GSLA"].values[3, 4])
    # A cell with no value comes back as null.
    assert empty.json()["variables"]["GSLA"]["value"] is None


def test_point_out_of_bounds(client):
    # Fixture grid covers lat -40..-30, lon 140..150. A point well south of that
    # must 404 rather than silently snapping to the edge cell (method="nearest").
    with patch(
        "data_access_service.core.tiler_routes.shared.load_slice",
        return_value=_make_sparse(),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/point?date=2024-01-01T00:00:00Z&lat=-55.46&lon=145"
        )
    assert response.status_code == 404


def _straddle_sparse() -> SparseSlice:
    """A 170..185°E grid, crossing 180 like GSLA's."""
    lat = np.linspace(-40, -30, 8)
    lon = np.arange(170.0, 185.01, 1.0)
    data = np.arange(len(lat) * len(lon), dtype=float).reshape(len(lat), len(lon))
    return sparse_of(
        xr.Dataset(
            {
                "GSLA": xr.DataArray(
                    data, dims=["lat", "lon"], coords={"lat": lat, "lon": lon}
                )
            }
        )
    )


def test_point_takes_minus_180_to_180_on_a_grid_past_180(client):
    with patch(
        "data_access_service.core.tiler_routes.shared.load_slice",
        return_value=_straddle_sparse(),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/point"
            "?date=2024-01-01T00:00:00Z&lat=-35&lon=-178"
        )
    assert response.status_code == 200
    # Grid lon 182, returned as -178.
    assert response.json()["lon"] == -178.0


def test_point_rejects_lon_past_180(client):
    response = client.get(
        "/api/v1/das/tiler/data_tiles/sea_level_anomaly/point"
        "?date=2024-01-01T00:00:00Z&lat=-35&lon=182"
    )
    assert response.status_code == 422


def test_point_west_of_a_grid_past_180_is_out_of_bounds(client):
    with patch(
        "data_access_service.core.tiler_routes.shared.load_slice",
        return_value=_straddle_sparse(),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/point"
            "?date=2024-01-01T00:00:00Z&lat=-35&lon=-100"
        )
    assert response.status_code == 404


def test_point_on_a_global_minus_180_to_180_grid_is_not_shifted(client):
    lat = np.linspace(-40, -30, 8)
    lon = np.arange(-179.875, 180.0, 0.25)
    sparse = sparse_of(
        xr.Dataset(
            {
                "GSLA": xr.DataArray(
                    np.ones((len(lat), len(lon))),
                    dims=["lat", "lon"],
                    coords={"lat": lat, "lon": lon},
                )
            }
        )
    )
    url = (
        "/api/v1/das/tiler/data_tiles/sea_level_anomaly/point"
        "?date=2024-01-01T00:00:00Z&lat=-35&lon="
    )
    with patch(
        "data_access_service.core.tiler_routes.shared.load_slice",
        return_value=sparse,
    ):
        lons = {
            q: client.get(url + q).json()["lon"] for q in ("-100.1", "-179.8", "179.8")
        }
    assert lons == {"-100.1": -100.125, "-179.8": -179.875, "179.8": 179.875}


# --- /manifest (products availability) ---


def _avail(dates: list[str]) -> list[tuple[str, pd.Timestamp]]:
    """Build a get_available_dates-shaped [(iso_string, timestamp), ...] fixture."""
    return [(d, pd.Timestamp(d)) for d in dates]


def test_availability_ok(client):
    with (
        patch(
            "data_access_service.core.tiler_routes.products.iter_product_items",
            return_value=list(_FAKE_PRODUCTS.items()),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.get_available_dates",
            return_value=_avail(["2024-06-01", "2024-07-01"]),
        ),
    ):
        response = client.get("/api/v1/das/tiler/data_tiles/manifest")
    assert response.status_code == 200
    body = response.json()
    assert body["products"] == {
        "product_a": {
            "available_dates": ["2024-06-01", "2024-07-01"],
            "full_date_range": {"start": "2024-06-01", "end": "2024-07-01"},
            "original_date_range": None,
        }
    }
    assert "max_lods" not in body
    assert "data_tile" not in body


def test_availability_original_date_range(client):
    meta = SimpleNamespace(
        original_date_range=(
            "2024-05-01T00:00:00.000000000Z",
            "2024-08-01T00:00:00.000000000Z",
        )
    )
    with (
        patch(
            "data_access_service.core.tiler_routes.products.iter_product_items",
            return_value=list(_FAKE_PRODUCTS.items()),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.get_available_dates",
            return_value=_avail(["2024-06-01", "2024-07-01"]),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.get_loaded_store_metadata",
            return_value=meta,
        ),
    ):
        response = client.get("/api/v1/das/tiler/data_tiles/manifest")
    product = response.json()["products"]["product_a"]
    assert product["full_date_range"] == {"start": "2024-06-01", "end": "2024-07-01"}
    assert product["original_date_range"] == {
        "start": "2024-05-01T00:00:00Z",
        "end": "2024-08-01T00:00:00Z",
    }


def test_availability_date_filters(client):
    all_dates = ["2024-01-01", "2024-06-01", "2024-09-01", "2024-12-01"]
    with (
        patch(
            "data_access_service.core.tiler_routes.products.iter_product_items",
            return_value=list(_FAKE_PRODUCTS.items()),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.get_available_dates",
            return_value=_avail(all_dates),
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/manifest?from=2024-06-01T00:00:00Z&to=2024-09-01T00:00:00Z"
        )
    assert response.status_code == 200
    product = response.json()["products"]["product_a"]
    assert product["available_dates"] == ["2024-06-01", "2024-09-01"]
    # full_date_range spans the full dataset, not the from/to-filtered subset.
    assert product["full_date_range"] == {"start": "2024-01-01", "end": "2024-12-01"}


def test_availability_no_from_is_unbounded(client):
    # With no `from`, nothing is excluded on the lower end — from defaults to
    # no lower bound, not a fixed window.
    with (
        patch(
            "data_access_service.core.tiler_routes.products.iter_product_items",
            return_value=list(_FAKE_PRODUCTS.items()),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.get_available_dates",
            return_value=_avail(["2020-01-01"]),
        ),
    ):
        response = client.get("/api/v1/das/tiler/data_tiles/manifest")
    assert response.status_code == 200
    product = response.json()["products"]["product_a"]
    assert product["available_dates"] == ["2020-01-01"]
    assert product["full_date_range"] == {"start": "2020-01-01", "end": "2020-01-01"}


def test_availability_metadata_uuid_filters_to_matching_products(client):
    products = {
        "product_a": Product(
            id="product_a",
            store="a",
            variable="VAR",
            metadata_uuid="uuid-1",
        ),
        "product_b": Product(
            id="product_b",
            store="b",
            variable="VAR",
            metadata_uuid="uuid-2",
        ),
    }
    with (
        patch(
            "data_access_service.core.tiler_routes.products.iter_product_items",
            return_value=list(products.items()),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.get_available_dates",
            return_value=_avail(["2024-01-01"]),
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/manifest?metadata_uuid=uuid-1"
        )
    assert response.status_code == 200
    products_out = response.json()["products"]
    assert "product_a" in products_out
    assert "product_b" not in products_out


def test_availability_metadata_uuid_no_match_is_404(client):
    with patch(
        "data_access_service.core.tiler_routes.products.iter_product_items",
        return_value=list(_FAKE_PRODUCTS.items()),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/manifest?metadata_uuid=does-not-exist"
        )
    assert response.status_code == 404
    assert "does-not-exist" in response.json()["detail"]


def test_availability_no_metadata_uuid_returns_every_product(client):
    with (
        patch(
            "data_access_service.core.tiler_routes.products.iter_product_items",
            return_value=list(_FAKE_PRODUCTS.items()),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.get_available_dates",
            return_value=_avail(["2024-01-01"]),
        ),
    ):
        response = client.get("/api/v1/das/tiler/data_tiles/manifest")
    assert response.status_code == 200
    assert "product_a" in response.json()["products"]


def test_availability_skips_products_whose_store_failed_to_load(client):
    with (
        patch(
            "data_access_service.core.tiler_routes.products.iter_product_items",
            return_value=list(_FAKE_PRODUCTS.items()),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.is_store_available",
            return_value=False,
        ),
    ):
        response = client.get("/api/v1/das/tiler/data_tiles/manifest")
    assert response.status_code == 200
    assert "product_a" not in response.json()["products"]


def test_availability_no_dates_in_range(client):
    with (
        patch(
            "data_access_service.core.tiler_routes.products.iter_product_items",
            return_value=list(_FAKE_PRODUCTS.items()),
        ),
        patch(
            "data_access_service.core.tiler_routes.products.get_available_dates",
            return_value=_avail(["2020-01-01"]),
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/data_tiles/manifest?to=2019-01-01T00:00:00Z"
        )
    assert response.status_code == 200
    product = response.json()["products"]["product_a"]
    assert product["available_dates"] == []
    # No dates in range, but the product still has data, so full_date_range is populated.
    assert product["full_date_range"] == {"start": "2020-01-01", "end": "2020-01-01"}


def test_manifest_same_under_visual_tiles(client):
    ds = _make_ds()
    ds["GSLA"].attrs["flag_values"] = [0, 1]
    ds["GSLA"].attrs["flag_meanings"] = "low high"
    with (
        patch(
            "data_access_service.core.tiler_routes.products.get_lod_grids",
            return_value=_LOD_GRIDS,
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.load_slice",
            return_value=_make_sparse(ds),
        ),
    ):
        data = client.get(
            "/api/v1/das/tiler/data_tiles/sea_level_anomaly/manifest.json?date=2024-01-01T00:00:00Z"
        )
        visual = client.get(
            "/api/v1/das/tiler/visual_tiles/sea_level_anomaly/manifest.json?date=2024-01-01T00:00:00Z"
        )
    assert data.status_code == visual.status_code == 200
    assert data.json() == visual.json()
    assert visual.json()["flagValues"] == [0, 1]
    assert "valueUnit" not in visual.json()


def test_manifest_value_unit(client):
    ds = _make_ds()
    ds["GSLA"].attrs["units"] = "m"
    with (
        patch(
            "data_access_service.core.tiler_routes.products.get_lod_grids",
            return_value=_LOD_GRIDS,
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.load_slice",
            return_value=_make_sparse(ds),
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/visual_tiles/sea_level_anomaly/manifest.json?date=2024-01-01T00:00:00Z"
        )
    assert response.status_code == 200
    assert response.json()["valueUnit"] == "m"
