import functools
import logging
import math

from anyio.to_thread import run_sync
import numpy as np
import pandas as pd
from fastapi import APIRouter, HTTPException, Path, Query, Request, Response
from fastapi.openapi.models import Example

from data_access_service.config.http_cache import (
    IMMUTABLE_CACHE_HEADERS,
    REVALIDATE_CACHE_HEADERS,
)
from data_access_service.tiler.schemas.data_tiles import DataTileManifestResponse
from data_access_service.tiler.schemas.products import (
    ManifestResponse,
    PointResponse,
    ProductConfig,
    VariableValue,
)
from data_access_service.tiler.services.colormap.categorical import (
    is_categorical_variable,
)
from data_access_service.tiler.services.caching.deduper import Deduper
from data_access_service.tiler.services.product.manifest import render_manifest
from data_access_service.tiler.utils.dates import str_to_utc_timestamp, ts_to_utc_iso
from data_access_service.tiler.services.product.product import Product, get_lod_grids
from data_access_service.tiler.services.product.registry import (
    iter_product_items,
    iter_products,
)
from data_access_service.tiler.services.store.registry import (
    get_available_dates,
    get_loaded_store_metadata,
    is_store_available,
)
from data_access_service.tiler.services.store.sparse_grid import SparseSlice
from data_access_service.tiler.services.store.spatial import wrap_lon

from .shared import (
    DATE_EX,
    PRODUCT_EX,
    TILE_THREAD_LIMITER,
    ClientDisconnected,
    get_product_or_404,
    is_store_available_or_404,
    load_slice_or_404,
    parse_date_or_422,
    resolve_timestamp_or_404,
    run_cancellable,
)

logger = logging.getLogger(__name__)

router = APIRouter()

_manifest_dedup = Deduper()


def _to_grid_lon(sparse: SparseSlice, lon: float) -> float:
    """A -180..180 ``lon`` on the grid's own lon range, which may run past 180."""
    return lon + 360.0 if lon < float(sparse.lon.min()) else lon


def _require_point_in_bounds(sparse: SparseSlice, lat: float, lon: float) -> None:
    """404 if (lat, lon) is outside the data, instead of snapping to the edge."""
    lon_min, lon_max, lat_min, lat_max = sparse.bounds()
    if not (lat_min <= lat <= lat_max and lon_min <= lon <= lon_max):
        raise HTTPException(
            status_code=404,
            detail=(
                f"Point ({lat}, {lon}) is outside the data bounds "
                f"(lat {lat_min}..{lat_max}, lon {lon_min}..{lon_max})"
            ),
        )


def _is_categorical(product: Product) -> bool | None:
    """Whether the product's variable has CF flag_values. A variable pair is
    never categorical. None if the store didn't load."""
    if isinstance(product.variable, list):
        return False
    meta = get_loaded_store_metadata(product.store)
    var = meta.variables.get(product.variable) if meta is not None else None
    return None if var is None else is_categorical_variable(var.attrs)


@router.get(
    "/products",
    summary="List products",
    response_model=list[ProductConfig],
)
async def get_products(response: Response):
    response.headers.update(REVALIDATE_CACHE_HEADERS)
    return [
        ProductConfig.from_product(p, categorical=_is_categorical(p))
        for p in iter_products()
    ]


@router.get(
    "/manifest",
    summary="Products availability",
    description=(
        "Returns available dates for every product, or only products belonging to "
        "a given metadata_uuid. `from` and `to` are unbounded by default."
    ),
    response_model=ManifestResponse,
)
async def get_products_availability(
    response: Response,
    from_date: str | None = Query(
        None,
        alias="from",
        description=(
            "Start instant (inclusive), full UTC ISO-8601 timestamp. "
            "Defaults to no lower bound."
        ),
        openapi_examples={"default": Example(value="2024-01-01T00:00:00Z")},
    ),
    to_date: str | None = Query(
        None,
        alias="to",
        description=(
            "End instant (inclusive), full UTC ISO-8601 timestamp. "
            "Defaults to no upper bound."
        ),
        openapi_examples={"default": Example(value="2024-12-31T00:00:00Z")},
    ),
    metadata_uuid: str | None = Query(
        None,
        description=(
            "Restrict results to products linked to this GeoNetwork/STAC collection "
            "UUID. Defaults to every registered product. 404s if no product matches."
        ),
    ),
):
    from_ts = parse_date_or_422(from_date) if from_date else None
    to_ts = parse_date_or_422(to_date) if to_date else None

    items = iter_product_items()
    if metadata_uuid is not None:
        items = [
            (product_id, product)
            for product_id, product in items
            if product.metadata_uuid == metadata_uuid
        ]
        if not items:
            raise HTTPException(
                status_code=404,
                detail=f"No products found for metadata_uuid {metadata_uuid!r}.",
            )

    products = {}
    for product_id, product in items:
        if not is_store_available(product.store):
            continue

        all_dates = get_available_dates(product.store, product.variables)
        if not all_dates:
            continue
        # full_date_range ignores from/to; available_dates doesn't.
        dates = [
            d
            for d, ts in all_dates
            if (from_ts is None or ts >= from_ts) and (to_ts is None or ts <= to_ts)
        ]
        meta = get_loaded_store_metadata(product.store)
        original = meta.original_date_range if meta is not None else None
        products[product_id] = {
            "original_date_range": (
                {
                    "start": ts_to_utc_iso(str_to_utc_timestamp(original[0])),
                    "end": ts_to_utc_iso(str_to_utc_timestamp(original[1])),
                }
                if original
                else None
            ),
            "available_dates": dates,
            "full_date_range": {
                "start": all_dates[0][0] if all_dates else None,
                "end": all_dates[-1][0] if all_dates else None,
            },
        }

    response.headers.update(REVALIDATE_CACHE_HEADERS)
    return {"products": products}


@router.get(
    "/{product_id}/point",
    summary="Point value lookup",
    description=(
        "Returns the value(s) of all product variables at the nearest grid cell to the given lat/lon. "
        "`lon` is in -180..180, and so is the returned cell's lon. "
        "`date` must be one of the exact UTC timestamps returned by `/manifest`'s `available_dates`."
    ),
    response_model=PointResponse,
)
async def get_point(
    response: Response,
    product_id: str = Path(openapi_examples=PRODUCT_EX),
    date: str = Query(openapi_examples=DATE_EX),
    lat: float = Query(..., openapi_examples={"default": Example(value=-33.8)}),
    lon: float = Query(
        ..., ge=-180, le=180, openapi_examples={"default": Example(value=151.2)}
    ),
):
    product = get_product_or_404(product_id)
    is_store_available_or_404(product)
    ts = parse_date_or_422(date)
    resolve_timestamp_or_404(product, ts)

    result = await run_sync(
        functools.partial(_load_point, product, ts, lat, lon),
        limiter=TILE_THREAD_LIMITER,
    )

    response.headers.update(IMMUTABLE_CACHE_HEADERS)
    return result


def _load_point(
    product: Product, ts: pd.Timestamp, lat: float, lon: float
) -> PointResponse:
    variables = product.variables
    sparse = load_slice_or_404(
        product.store, ts, variables, ocean_masked=product.ocean_masked
    )

    lon = _to_grid_lon(sparse, lon)
    _require_point_in_bounds(sparse, lat, lon)
    # The nearest grid cell.
    i = int(np.abs(sparse.lat - lat).argmin())
    j = int(np.abs(sparse.lon - lon).argmin())

    values: dict[str, VariableValue] = {}
    for var in variables:
        v = sparse.grids[var].value_at(i, j)
        values[var] = VariableValue(
            value=None if math.isnan(v) else v,
            units=sparse.attrs[var].get("units"),
        )

    return PointResponse(
        lat=float(sparse.lat[i]),
        lon=wrap_lon(float(sparse.lon[j])),
        variables=values,
    )


@router.get(
    "/{product_id}/manifest.json",
    summary="Tile manifest",
    description=(
        "Returns the bounds, LOD grid dimensions and value ranges for a product on a given date. "
        "Same response under data_tiles and visual_tiles. "
        "Required for decoding raw data tiles — provides `valueRange` for scalar products and `uRange`/`vRange` for UV vector products. "
        "For visual tiles, `valueRange` is the range tiles are coloured by when `rescale` is omitted. "
        "`valueUnit` (`uUnit`/`vUnit` for vector products) is the variable's units; absent for categorical products. "
        "Categorical products also return `flagValues` and, when available, `flagMeanings`. "
        "`date` must be one of the exact UTC timestamps returned by `/manifest`'s `available_dates`."
    ),
    response_model=DataTileManifestResponse,
    response_model_exclude_none=True,
)
async def get_manifest(
    request: Request,
    response: Response,
    product_id: str = Path(openapi_examples=PRODUCT_EX),
    date: str = Query(openapi_examples=DATE_EX),
):
    product = get_product_or_404(product_id)
    is_store_available_or_404(product)
    ts = parse_date_or_422(date)
    resolve_timestamp_or_404(product, ts)
    get_lod_grids(product)
    variables = product.variables
    key = (product.id, ts)

    def _do_render() -> dict:
        sparse = load_slice_or_404(
            product.store, ts, variables, ocean_masked=product.ocean_masked
        )
        return render_manifest(product, sparse)

    try:
        manifest = await run_cancellable(
            request, functools.partial(_manifest_dedup.dedupe, key, _do_render)
        )
    except ClientDisconnected as e:
        raise HTTPException(status_code=499, detail="Client disconnected") from e
    response.headers.update(IMMUTABLE_CACHE_HEADERS)
    return DataTileManifestResponse(**manifest)
