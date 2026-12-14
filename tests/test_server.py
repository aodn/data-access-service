import asyncio
import threading
from unittest.mock import AsyncMock, MagicMock, patch

import duckdb
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from starlette.testclient import TestClient

from data_access_service import server
from data_access_service.core.tiler_routes.shared import mark_tiler_ready
from data_access_service.server import app
from data_access_service.tiler.services.product.product import Product
from data_access_service.tiler.services.product.registry import PRODUCTS
from data_access_service.core.routes.auth import api_key_auth

# A PNG large enough to clear GZipMiddleware's minimum_size, so the no-gzip assertion
# below exercises the content-type exclusion rather than passing on the size threshold.
_BIG_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 4000


@pytest.fixture(autouse=True)
def seed_products():
    """test_gzip_skips_image_tiles hits a real product route; seed the one it needs."""
    PRODUCTS["sea_level_anomaly"] = Product(
        id="sea_level_anomaly", store="sla", variable="GSLA"
    )
    yield
    PRODUCTS.pop("sea_level_anomaly", None)


@pytest.fixture
def client():
    """Entering TestClient as a context manager triggers lifespan / api_setup.
    Mock API so that does not also trigger a real (slow, network-bound)
    API.initialize_metadata() call. Routes are registered once at import time."""
    mock_instance = MagicMock()
    mock_instance.get_api_status.return_value = True
    mark_tiler_ready()
    app.dependency_overrides[api_key_auth] = lambda: "testing"
    with patch("data_access_service.server.API", return_value=mock_instance):
        with TestClient(app, raise_server_exceptions=True) as c:
            yield c
    del app.dependency_overrides[api_key_auth]


@pytest.fixture
def production_app(mocker):
    mocker.patch.object(server, "Config").get_config.return_value = object()
    mocker.patch.object(server, "api_setup")
    mocker.patch.object(server, "SitesDuckDBClient")
    mocker.patch.object(server, "init_estimation_client")
    mocker.patch.object(server, "init_tiler_duckdb_client")
    mocker.patch.object(server, "init_data_index_client")
    mocker.patch.object(server, "build_repositories")
    scheduler = mocker.patch.object(server, "TaskScheduler").return_value
    scheduler.start_with_initial_run = AsyncMock()
    mocker.patch.object(server, "run_tiler_warmup")
    mocker.patch.object(server, "close_estimation_client")
    mocker.patch.object(server, "close_tiler_duckdb_client")
    mocker.patch.object(server, "close_data_index_client")
    mocker.patch.object(server, "os")
    mocker.patch.object(server, "open", create=True)
    return FastAPI(lifespan=server.lifespan)


@pytest.mark.asyncio
async def test_serve_during_cache_load_and_wait_before_close(production_app, mocker):
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()
    finished = threading.Event()
    served = asyncio.Event()
    closed_after_load = []

    def load():
        loop.call_soon_threadsafe(started.set)
        if release.wait(timeout=10):
            finished.set()

    mocker.patch.object(server, "load_data_index_coverage", side_effect=load)
    server.close_data_index_client.side_effect = lambda: closed_after_load.append(
        finished.is_set()
    )

    async def serve():
        async with server.lifespan(production_app):
            server.init_data_index_client.assert_called_once_with()
            await started.wait()
            async with AsyncClient(
                transport=ASGITransport(app=production_app), base_url="http://test"
            ) as client:
                response = await client.get("/openapi.json")
            assert response.status_code == 200
            assert not finished.is_set()
            served.set()

    task = asyncio.create_task(serve())
    try:
        await asyncio.wait_for(served.wait(), timeout=5)
        assert not task.done()
        server.close_data_index_client.assert_not_called()
    finally:
        release.set()
        await asyncio.wait_for(task, timeout=5)
    assert closed_after_load == [True]


@pytest.mark.asyncio
async def test_cache_recovers_from_duckdb_timeout(mocker):
    mocker.patch.object(server, "_CACHE_RETRY_DELAYS", (0, 0))
    error = duckdb.IOException("Timeout was reached error for HTTP GET")
    load = mocker.patch.object(
        server, "load_data_index_coverage", side_effect=[error, None]
    )
    await server._warm_data_index(asyncio.Event())
    assert load.call_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error, attempts",
    [
        (TimeoutError(), 3),
        (duckdb.IOException("disk full"), 1),
        (duckdb.HTTPException("HTTP GET https://example.com/503/file (HTTP 403)"), 1),
        (duckdb.HTTPException("HTTP GET https://example.com/file (HTTP 503)"), 3),
    ],
)
async def test_cache_failure_is_logged_and_retries_are_bounded(
    mocker, caplog, error, attempts
):
    mocker.patch.object(server, "_CACHE_RETRY_DELAYS", (0, 0))
    load = mocker.patch.object(server, "load_data_index_coverage", side_effect=error)
    await server._warm_data_index(asyncio.Event())
    assert load.call_count == attempts
    assert "Data-index cache load failed" in caplog.text


@pytest.mark.asyncio
async def test_shutdown_interrupts_cache_backoff(mocker):
    retrying = asyncio.Event()
    mocker.patch.object(
        server.logger, "exception", side_effect=lambda *args: retrying.set()
    )
    load = mocker.patch.object(
        server, "load_data_index_coverage", side_effect=TimeoutError()
    )
    async with asyncio.timeout(3):
        async with server._data_index_warmup():
            await retrying.wait()
    load.assert_called_once_with()


def test_openapi_schema(client):
    response = client.get("/openapi.json")
    assert response.status_code == 200
    assert "paths" in response.json()


def test_gzip_compresses_json(client):
    # /openapi.json is well over minimum_size, so a gzip-capable client must get it compressed.
    response = client.get("/openapi.json", headers={"Accept-Encoding": "gzip"})
    assert response.status_code == 200
    assert response.headers.get("content-encoding") == "gzip"


def test_gzip_skips_image_tiles(client):
    # PNG tiles are already compressed; gzipping them wastes CPU. The image/* deny-list
    # entry must keep them uncompressed even though the body exceeds minimum_size and the
    # client advertises gzip. This guards the Starlette-global monkeypatch in main.py.
    with (
        patch("data_access_service.core.tiler_routes.shared.load_slice"),
        patch(
            "data_access_service.core.tiler_routes.shared.resolve_timestamp",
            return_value="raw-ts",
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.is_store_available",
            return_value=True,
        ),
        patch(
            "data_access_service.core.tiler_routes.visual_tiles.render_tile",
            return_value=_BIG_PNG,
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/visual_tiles/sea_level_anomaly/5/0/0.png?date=2024-01-01T00:00:00Z",
            headers={"Accept-Encoding": "gzip"},
        )
    assert response.status_code == 200
    assert response.headers["content-type"] == "image/png"
    assert response.headers.get("content-encoding") != "gzip"


def test_duckdb_out_of_memory_returns_503(client):
    # DuckDB hitting memory_limit is a load problem, so tell the client to retry.
    with (
        patch("data_access_service.core.tiler_routes.shared.load_slice"),
        patch(
            "data_access_service.core.tiler_routes.shared.resolve_timestamp",
            return_value="raw-ts",
        ),
        patch(
            "data_access_service.core.tiler_routes.shared.is_store_available",
            return_value=True,
        ),
        patch(
            "data_access_service.core.tiler_routes.visual_tiles.render_tile",
            side_effect=duckdb.OutOfMemoryException("Out of Memory Error"),
        ),
    ):
        response = client.get(
            "/api/v1/das/tiler/visual_tiles/sea_level_anomaly/5/0/0.png?date=2024-01-01T00:00:00Z",
        )
    assert response.status_code == 503
    assert response.headers["retry-after"] == "3"
    assert response.headers["cache-control"] == "no-store"
