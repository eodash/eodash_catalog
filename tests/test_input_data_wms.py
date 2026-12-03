import json
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from pystac import Catalog, Item, Link

from eodash_catalog.endpoints import add_visualization_info, handle_GeoDB_endpoint, handle_tipg_endpoint
from eodash_catalog.sh_endpoint import build_sh_wms_url
from eodash_catalog.stac_handling import build_input_data_wms_link
from eodash_catalog.utils import Options

CDSE_WMS = "https://sh.dataspace.copernicus.eu/ogc/wms/"
LEGACY_WMS = "https://services.sentinel-hub.com/ogc/wms/"
INPUT_TIME = "2024-06-01T10:00:00+00:00"


def _get_input_data_wms_links(monkeypatch, handler, input_data: list[dict], instance_config: dict) -> dict[str, Link]:
    endpoint_config = {
        "EndPoint": "https://data.example.com/",
        "Name": "GeoDB" if handler == handle_GeoDB_endpoint else "tipg",
        "Database": "test",
        "CollectionId": "observations",
        "InputData": input_data,
        **instance_config,
    }
    collection_config = {"Name": "test", "Title": "Observations", "Description": "Test observations", "Locations": True}
    location = {"aoi": "52.13,13.09", "aoi_id": "AOI", "city": "Berlin", "country": "DE"}
    observations = [
        {"time": (datetime.fromisoformat(INPUT_TIME) + timedelta(days=index)).isoformat(), "input_data": mapping["Identifier"]}
        for index, mapping in enumerate(input_data)
    ]

    def mock_get(url: str) -> Mock:
        if url.endswith("/collections/observations_geometries/items"):
            return Mock(status_code=200, json=Mock(return_value=[location]))
        if "/collections/observations_timeseries_by_id/items?target_id=AOI&" in url:
            return Mock(status_code=200, json=Mock(return_value=observations))
        if url.startswith("https://data.example.com/test_observations?select="):
            return Mock(status_code=200, text=json.dumps([{**location, **observation} for observation in observations]))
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
    links = {}
    for item in collection.get_child("AOI").get_items():
        [link] = item.get_links("wms")
        assert link.title is not None
        links[link.title] = link
    return links


@pytest.mark.parametrize("handler", [handle_GeoDB_endpoint, handle_tipg_endpoint], ids=["geodb", "tipg"])
@pytest.mark.parametrize(
    ("url", "instance_config", "expected_url", "expected_time"),
    [
        pytest.param(
            LEGACY_WMS,
            {"InstanceId": "configured-id"},
            LEGACY_WMS + "configured-id",
            "2024-06-01T10:00:00Z/2024-06-02T09:59:59Z",
            id="legacy-configured-instance",
        ),
        pytest.param(
            LEGACY_WMS,
            {},
            LEGACY_WMS + "default-id",
            "2024-06-01T10:00:00Z/2024-06-02T09:59:59Z",
            id="legacy-default-instance",
        ),
        pytest.param(
            "https://maps.example.com/wms?source=sentinel-hub.com",
            {},
            "https://maps.example.com/wms?source=sentinel-hub.com",
            INPUT_TIME,
            id="ordinary-wms",
        ),
    ],
)
def test_input_data_wms_link(monkeypatch, handler, url, instance_config, expected_url, expected_time):
    monkeypatch.setenv("SH_INSTANCE_ID", "default-id")
    input_config = {"Identifier": "observation", "Url": url, "Type": "WMS", "Layers": "test-layer"}

    link = _get_input_data_wms_links(monkeypatch, handler, [input_config], instance_config)["observation"]
    assert link.target == expected_url
    assert link.extra_fields["wms:layers"] == ["test-layer"]
    assert link.extra_fields["wms:dimensions"] == {"TIME": expected_time}


@pytest.mark.parametrize("handler", [handle_GeoDB_endpoint, handle_tipg_endpoint], ids=["geodb", "tipg"])
def test_input_data_mappings_use_independent_custom_instances(monkeypatch, handler):
    monkeypatch.setenv("SH_INSTANCE_ID_PRIMARY", "primary-id")
    monkeypatch.setenv("SH_INSTANCE_ID_SECONDARY", "secondary-id")
    monkeypatch.setenv("SH_INSTANCE_ID_RESOURCE", "resource-id")
    input_data = [
        {
            "Identifier": "primary",
            "Url": "https://sh.dataspace.copernicus.eu",
            "Type": "WMS",
            "Layers": "primary-layer",
            "CustomSHEnvId": "PRIMARY",
            "TimeDelta": 15,
        },
        {
            "Identifier": "secondary",
            "Url": CDSE_WMS,
            "Type": "WMS",
            "Layers": "secondary-layer",
            "CustomSHEnvId": "SECONDARY",
        },
        {
            "Identifier": "mapping_instance",
            "Url": CDSE_WMS,
            "Type": "WMS",
            "Layers": "mapping-instance-layer",
            "InstanceId": "mapping-instance-id",
        },
        {"Identifier": "default", "Url": CDSE_WMS, "Type": "WMS", "Layers": "default-layer"},
    ]

    links = _get_input_data_wms_links(monkeypatch, handler, input_data, {"InstanceId": "configured-id", "CustomSHEnvId": "RESOURCE"})

    assert {name: link.target for name, link in links.items()} == {
        "primary": CDSE_WMS + "primary-id",
        "secondary": CDSE_WMS + "secondary-id",
        "mapping_instance": CDSE_WMS + "mapping-instance-id",
        "default": CDSE_WMS + "configured-id",
    }
    assert links["primary"].extra_fields["wms:dimensions"] == {"TIME": "2024-06-01T10:00:00Z/2024-06-01T10:14:59Z"}
    assert links["secondary"].extra_fields["wms:dimensions"] == {"TIME": "2024-06-02T10:00:00Z/2024-06-03T09:59:59Z"}


def test_cdse_visualization_uses_custom_instance_id(monkeypatch):
    monkeypatch.setenv("SH_INSTANCE_ID_CDSE_TEST", "custom-id")
    item = Item(id="test", geometry=None, bbox=None, datetime=datetime.fromisoformat(INPUT_TIME), properties={})
    endpoint_config = {
        "Name": "Sentinel Hub WMS",
        "EndPoint": "https://sh.dataspace.copernicus.eu/api/v1/catalog/1.0.0/",
        "LayerId": "test-layer",
        "InstanceId": "configured-id",
        "CustomSHEnvId": "CDSE_TEST",
    }

    add_visualization_info(item, {"Title": "Observations"}, endpoint_config, {})

    [link] = item.get_links("wms")
    assert link.target == CDSE_WMS + "custom-id"


def test_build_sh_wms_url_defaults(monkeypatch):
    monkeypatch.setenv("SH_INSTANCE_ID", "default-id")
    url = build_sh_wms_url(LEGACY_WMS)
    assert url == LEGACY_WMS + "default-id"


def test_build_sh_wms_url_missing_instance_id(monkeypatch):
    monkeypatch.delenv("SH_INSTANCE_ID", raising=False)
    with pytest.raises(ValueError, match="Missing required Sentinel Hub instance ID"):
        build_sh_wms_url(LEGACY_WMS)


def test_build_sh_wms_url_missing_custom_env_var(monkeypatch):
    monkeypatch.delenv("SH_INSTANCE_ID_MISSING", raising=False)
    with pytest.raises(ValueError, match="Missing required environment variable 'SH_INSTANCE_ID_MISSING'"):
        build_sh_wms_url(LEGACY_WMS, custom_env_id="MISSING")


def test_build_sh_wms_url_invalid_url():
    with pytest.raises(ValueError, match="Invalid URL for Sentinel Hub WMS"):
        build_sh_wms_url("not-a-valid-url", instance_id="some-id")


def test_build_input_data_wms_link_without_raw_time_str():
    input_config = {"Identifier": "ordinary", "Url": "https://maps.example.com/wms", "Type": "WMS", "Layers": "test-layer"}
    endpoint_config = {"MimeType": "image/png"}
    dt = datetime(2024, 6, 1, 10, 0, 0, tzinfo=timezone.utc)
    link = build_input_data_wms_link(input_config, endpoint_config, dt)
    assert link.extra_fields["wms:dimensions"]["TIME"] == "2024-06-01T10:00:00Z"
