import json
from datetime import datetime
from unittest.mock import Mock

import pytest
from pystac import Catalog, Item

from eodash_catalog.endpoints import add_visualization_info, handle_GeoDB_endpoint, handle_tipg_endpoint
from eodash_catalog.utils import Options

CDSE_WMS = "https://sh.dataspace.copernicus.eu/ogc/wms/"
LEGACY_WMS = "https://services.sentinel-hub.com/ogc/wms/"
INPUT_TIME = "2024-06-01T10:00:00+00:00"


@pytest.mark.parametrize("handler", [handle_GeoDB_endpoint, handle_tipg_endpoint], ids=["geodb", "tipg"])
@pytest.mark.parametrize(
    ("url", "time_delta", "instance_config", "expected_url", "expected_time"),
    [
        pytest.param(
            CDSE_WMS + "{SH_INSTANCE_ID_DUMMY}?service=WMS",
            15,
            {"CustomSHEnvId": "CDSE_TEST", "InstanceId": "configured-id"},
            CDSE_WMS + "custom-id?service=WMS",
            "2024-06-01T10:00:00Z/2024-06-01T10:14:59Z",
            id="cdse-custom-instance-and-time-delta",
        ),
        pytest.param(
            LEGACY_WMS,
            None,
            {"InstanceId": "configured-id"},
            LEGACY_WMS + "configured-id",
            "2024-06-01T10:00:00Z/2024-06-02T09:59:59Z",
            id="legacy-configured-instance",
        ),
        pytest.param(
            LEGACY_WMS,
            None,
            {},
            LEGACY_WMS + "default-id",
            "2024-06-01T10:00:00Z/2024-06-02T09:59:59Z",
            id="legacy-default-instance",
        ),
        pytest.param(
            "https://maps.example.com/wms?source=sentinel-hub.com",
            None,
            {},
            "https://maps.example.com/wms?source=sentinel-hub.com",
            INPUT_TIME,
            id="ordinary-wms",
        ),
    ],
)
def test_input_data_wms_link(monkeypatch, handler, url, time_delta, instance_config, expected_url, expected_time):
    monkeypatch.setenv("SH_INSTANCE_ID", "default-id")
    monkeypatch.setenv("SH_INSTANCE_ID_CDSE_TEST", "custom-id")
    input_config = {"Identifier": "observation", "Url": url, "Type": "WMS", "Layers": "test-layer"}
    if time_delta is not None:
        input_config["TimeDelta"] = time_delta
    endpoint_config = {
        "EndPoint": "https://data.example.com/",
        "Name": "GeoDB" if handler == handle_GeoDB_endpoint else "tipg",
        "Database": "test",
        "CollectionId": "observations",
        "InputData": [input_config],
        **instance_config,
    }
    collection_config = {"Name": "test", "Title": "Observations", "Description": "Test observations", "Locations": True}
    location = {"aoi": "52.13,13.09", "aoi_id": "AOI", "city": "Berlin", "country": "DE"}
    observation = {"time": INPUT_TIME, "input_data": "observation"}

    def mock_get(url: str) -> Mock:
        if url.endswith("/collections/observations_geometries/items"):
            return Mock(status_code=200, json=Mock(return_value=[location]))
        if "/collections/observations_timeseries_by_id/items?target_id=AOI&" in url:
            return Mock(status_code=200, json=Mock(return_value=[observation]))
        if url.startswith("https://data.example.com/test_observations?select="):
            return Mock(status_code=200, text=json.dumps([{**location, **observation}]))
        raise AssertionError(f"Unexpected request: {url}")

    monkeypatch.setattr("eodash_catalog.endpoints.requests.get", mock_get)
    collection = handler(
        {"id": "test_catalog"},
        endpoint_config,
        collection_config,
        coll_path_rel_to_root_catalog="test_catalog",
        catalog=Catalog(id="test_root", description="root"),
        options=Options("unused", "unused", "unused", "unused", vd=None, ni=None, tn=None, gp=False, collections=[]),
    )

    [item] = collection.get_child("AOI").get_items()
    [link] = item.get_links("wms")
    assert link.target == expected_url
    assert link.extra_fields["wms:layers"] == ["test-layer"]
    assert link.extra_fields["wms:dimensions"] == {"TIME": expected_time}


def test_cdse_visualization_uses_custom_instance_id(monkeypatch):
    monkeypatch.setenv("SH_INSTANCE_ID_CDSE_TEST", "custom-id")
    item = Item(id="test", geometry=None, bbox=None, datetime=datetime.fromisoformat(INPUT_TIME), properties={})
    endpoint_config = {
        "Name": "Sentinel Hub WMS",
        "EndPoint": CDSE_WMS + "{SH_INSTANCE_ID_DUMMY}",
        "LayerId": "test-layer",
        "InstanceId": "configured-id",
        "CustomSHEnvId": "CDSE_TEST",
    }

    add_visualization_info(item, {"Title": "Observations"}, endpoint_config, {})

    [link] = item.get_links("wms")
    assert link.target == CDSE_WMS + "custom-id"
