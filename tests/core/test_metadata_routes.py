"""GET /metadata/{uuid}: the keys of a collection, cloud-optimised and data-index."""

from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from data_access_service.config.config import Config
from data_access_service.core import data_index
from data_access_service.core.descriptor import Coordinate, Descriptor, TimeRange
from data_access_service.core.routes import metadata as metadata_routes
from data_access_service.core.routes.auth import api_key_auth
from data_access_service.models.data_index_types import DataIndexProperties
from data_access_service.server import app

URL = f"{Config.BASE_URL}/metadata/uuid-1"
NOT_EXIST = {"not_exist": Descriptor(uuid="uuid-1")}

CO_KEY_JSON = {
    "uuid": "uuid-1",
    "dname": "a.parquet",
    "href": None,
    "lat": None,
    "lng": None,
    "depth": None,
    "type": "cloud_optimised",
    "time": None,
}
COVERAGE = DataIndexProperties(
    time=TimeRange(20150707, 20251130),
    lat=Coordinate(-45.2, -9.8),
    lng=Coordinate(110.1, 156.0),
    href=None,
)
DATA_INDEX_KEY_JSON = {
    "uuid": "uuid-1",
    "dname": "original_netcdfs",
    "href": None,
    "lat": {"min": -45.2, "max": -9.8},
    "lng": {"min": 110.1, "max": 156.0},
    "depth": None,
    "type": "data_index",
    "time": {"min_date": 20150707, "max_date": 20251130},
}


@pytest.fixture
def api():
    """A ready API instance, with auth bypassed."""
    mock = MagicMock()
    mock.get_api_status.return_value = True
    app.dependency_overrides[api_key_auth] = lambda: "test-key"
    with patch("data_access_service.server.API", return_value=mock):
        yield mock
    app.dependency_overrides.clear()


@pytest.fixture
def client(api):
    with TestClient(app) as c:
        yield c


def _co_keys():
    """The cloud-optimised keys of uuid-1, as the API caches them."""
    return {"a.parquet": Descriptor(uuid="uuid-1", dname="a.parquet")}


def _in_index(monkeypatch, found=True, coverage=COVERAGE):
    """Whether the data index has NetCDF files for the uuid, and their coverage."""
    lookup = MagicMock(return_value=coverage if found else None)
    monkeypatch.setattr(metadata_routes, "get_data_index_properties", lookup)
    return lookup


# The four cases of a collection: CO data and/or data-index files.


def test_co_data_and_data_index_files_return_both_kinds_of_key(
    monkeypatch, api, client
):
    cached = _co_keys()
    api.get_mapped_meta_data.return_value = cached
    _in_index(monkeypatch)

    response = client.get(URL)

    assert response.status_code == 200
    assert response.json() == {
        "a.parquet": CO_KEY_JSON,
        "original_netcdfs": DATA_INDEX_KEY_JSON,
    }
    # The cached keys of the API are not changed.
    assert list(cached) == ["a.parquet"]


def test_co_data_only_returns_the_co_keys(monkeypatch, api, client):
    api.get_mapped_meta_data.return_value = _co_keys()
    _in_index(monkeypatch, found=False)

    response = client.get(URL)

    assert response.status_code == 200
    assert response.json() == {"a.parquet": CO_KEY_JSON}


def test_data_index_files_only_return_the_original_netcdfs_key(
    monkeypatch, api, client
):
    api.get_mapped_meta_data.return_value = NOT_EXIST
    _in_index(monkeypatch)

    response = client.get(URL)

    assert response.status_code == 200
    assert response.json() == {"original_netcdfs": DATA_INDEX_KEY_JSON}


def test_files_with_no_time_and_no_box_return_null_coverage(monkeypatch, api, client):
    # Like Argo BGC: the portal hides both filters.
    api.get_mapped_meta_data.return_value = NOT_EXIST
    _in_index(
        monkeypatch,
        coverage=DataIndexProperties(time=None, lat=None, lng=None, href=None),
    )

    response = client.get(URL)

    assert response.status_code == 200
    key = response.json()["original_netcdfs"]
    assert key["time"] is None
    assert key["lat"] is None
    assert key["lng"] is None


def test_no_co_data_and_no_data_index_files_is_not_found(monkeypatch, api, client):
    api.get_mapped_meta_data.return_value = NOT_EXIST
    _in_index(monkeypatch, found=False)

    assert client.get(URL).status_code == 404


def test_metadata_schema_has_no_data_index_toggle():
    paths = app.openapi()["paths"]
    for suffix in ("/metadata", "/metadata/{uuid}"):
        operation = paths[f"{Config.BASE_URL}{suffix}"]["get"]
        assert "include_data_index" not in {
            param["name"] for param in operation.get("parameters", [])
        }


def test_list_of_all_collections_has_co_keys_only(monkeypatch, api, client):
    # GET /metadata (no uuid) is not changed: no data-index key is added.
    api.get_mapped_meta_data.return_value = {"uuid-1": _co_keys()}
    lookup = _in_index(monkeypatch)

    response = client.get(f"{Config.BASE_URL}/metadata")

    assert response.status_code == 200
    assert response.json() == {"uuid-1": {"a.parquet": CO_KEY_JSON}}
    lookup.assert_not_called()


def test_unavailable_snapshot_blocks_single_collection_metadata(
    api, client, monkeypatch
):
    monkeypatch.setattr(data_index, "_data_index_properties", None)
    api.get_mapped_meta_data.return_value = _co_keys()
    assert client.get(URL).status_code == 503
    api.get_mapped_meta_data.return_value = NOT_EXIST
    assert client.get(URL).status_code == 503
