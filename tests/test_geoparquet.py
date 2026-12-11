import json
import os
import shutil
from datetime import datetime, timezone
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import stac_geoparquet as stac_gp
from pystac import Asset, Collection, Extent, SpatialExtent, TemporalExtent
from shapely.geometry import Point

from eodash_catalog.endpoints import _populate_raw_source_collection
from eodash_catalog.stac_handling import load_fallback_collection_recursively
from eodash_catalog.utils import (
    Options,
)

# keeping unused imports as text fixtures
# ruff: noqa: F401,F811
from tests.test_generate import (
    catalog_location,
    catalog_output_folder,
    process_catalog_fixture,
)


@pytest.fixture
def test_options():
    outputpath = "build"
    # yield instead of return to run code below yield after fixture released from all tests
    yield Options(
        catalogspath="testing-catalogs",
        collectionspath="testing-collections",
        indicatorspath="testing-indicators",
        outputpath=outputpath,
        vd=None,
        ni=None,
        tn=None,
        gp=True,
        collections=[],
    )
    # cleanup output after tests finish
    shutil.rmtree(outputpath)


@pytest.mark.parametrize(
    ("file_size_config", "announces_size"),
    [({}, False), ({"FileSize": True}, True), ({"FileSize": False}, False)],
)
def test_remote_geoparquet_mirror_file_size(monkeypatch: pytest.MonkeyPatch, file_size_config: dict, announces_size: bool):
    href = "https://example.com/items.parquet"
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with pa.BufferOutputStream() as stream:
        pq.write_table(pa.table({"datetime": [timestamp], "geometry": [Point(1, 2).wkb]}), stream)
        content = stream.getvalue().to_pybytes()

    def get_parquet(url: str) -> SimpleNamespace:
        assert url == href
        return SimpleNamespace(status_code=200, content=content)

    monkeypatch.setattr("eodash_catalog.endpoints.requests.get", get_parquet)
    collection = Collection("remote", "Remote GeoParquet", Extent(SpatialExtent([[-180, -90, 180, 90]]), TemporalExtent([[None, None]])))
    options = Options(catalogspath="", collectionspath="", indicatorspath="", outputpath="", vd=False, ni=False, tn=False, gp=True, collections=[])

    endpoint_config = {"ParquetSource": href, **file_size_config}
    _populate_raw_source_collection(collection, {"id": "test"}, endpoint_config, "remote", options)

    asset = collection.to_dict()["assets"]["geoparquet"]
    assert asset["href"] == href
    assert asset["type"] == "application/vnd.apache.parquet"
    assert asset["roles"] == ["collection-mirror"]
    if announces_size:
        assert asset["file:size"] == len(content)
    else:
        assert "file:size" not in asset


def test_fallback_geoparquet_mirror_is_rewritten_with_page_index(monkeypatch: pytest.MonkeyPatch, tmp_path):
    collection_url = "https://example.com/remote/collection.json"
    parquet_url = "https://example.com/remote/items.parquet"
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    source_metadata = {b"geo": b'{"version": "1.1.0"}', b"stac-geoparquet": b'{"collection": {"id": "remote"}}'}
    table = pa.table({"datetime": [timestamp] * 3, "geometry": [Point(1, 2).wkb] * 3}).replace_schema_metadata(source_metadata)
    # published file has several row groups and no page index, so the test proves the local copy is rewritten
    with pa.BufferOutputStream() as stream:
        pq.write_table(table, stream, row_group_size=1)
        content = stream.getvalue().to_pybytes()

    published = Collection("remote", "Remote GeoParquet", Extent(SpatialExtent([[-180, -90, 180, 90]]), TemporalExtent([[None, None]])))
    published.add_asset("geoparquet", Asset(href="./items.parquet", media_type="application/vnd.apache.parquet"))
    responses = {
        collection_url: SimpleNamespace(status_code=200, json=published.to_dict),
        parquet_url: SimpleNamespace(status_code=200, content=content),
    }
    monkeypatch.setattr("eodash_catalog.stac_handling.requests.get", lambda url, timeout: responses[url])
    options = Options(
        catalogspath="", collectionspath="", indicatorspath="", outputpath=str(tmp_path), vd=False, ni=False, tn=False, gp=True, collections=[]
    )

    collection = load_fallback_collection_recursively(collection_url, {"id": "test"}, options, "remote")

    local_parquet_file = tmp_path / "test" / "remote" / "items.parquet"
    asset = collection.to_dict()["assets"]["geoparquet"]
    assert asset["href"] == "./items.parquet"
    assert asset["file:size"] == os.path.getsize(local_parquet_file)
    local = pq.ParquetFile(local_parquet_file)
    for key, value in source_metadata.items():
        assert local.schema_arrow.metadata[key] == value
    assert local.metadata.num_row_groups == 3
    for row_group in range(local.metadata.num_row_groups):
        for column in range(local.metadata.num_columns):
            assert local.metadata.row_group(row_group).column(column).has_offset_index


def test_geoparquet_geojson_items(catalog_output_folder):
    collection_name = "crop_forecast_at"
    root_collection_path = os.path.join(catalog_output_folder, collection_name)
    child_collection_path = os.path.join(root_collection_path, collection_name)

    with open(os.path.join(child_collection_path, "collection.json")) as fp:
        collection_json = json.load(fp)
        # check if parquet source is present in assets
        assert "geoparquet" in collection_json["assets"]
        parquet_asset = collection_json["assets"]["geoparquet"]
        assert parquet_asset["type"] == "application/vnd.apache.parquet"
        items_path = os.path.join(child_collection_path, parquet_asset["href"].split("/")[-1])
        assert os.path.exists(items_path)
        # size is advertised so the client does not have to probe the mirror over HTTP
        assert "https://stac-extensions.github.io/file/v2.1.0/schema.json" in collection_json["stac_extensions"]
        assert parquet_asset["file:size"] == os.path.getsize(items_path)

    # page index lets the client skip pages instead of reading whole column chunks
    column = pa.parquet.ParquetFile(items_path).metadata.row_group(0).column(0)
    assert column.has_column_index
    assert column.has_offset_index

    with open(items_path, "rb") as fp:
        table = pa.parquet.read_table(fp)
        items = list(stac_gp.arrow.stac_table_to_items(table))
        item = items[0]
        # mimetype saved correctly
        assert item["assets"]["vector_data"]["type"] == "application/geo+json"
        # epsg code is saved to item,
        # proj:epsg is moved to properties by stac-geoparquet
        assert item["properties"]["proj:epsg"] == 3035
        # epsg code is saved to assets
        assert item["assets"]["vector_data"]["proj:epsg"] == 3035


def test_cog_geoparquet_items(catalog_output_folder):
    collection_name = "solar_energy"
    root_collection_path = os.path.join(catalog_output_folder, collection_name)
    child_collection_path = os.path.join(root_collection_path, collection_name)
    items_path = os.path.join(child_collection_path, "items.parquet")
    assert os.path.exists(items_path)
    with open(items_path, "rb") as fp:
        table = pa.parquet.read_table(fp)
        items = list(stac_gp.arrow.stac_table_to_items(table))
        item = items[0]
        # mimetype saved correctly
        assert item["assets"]["solar_power"]["type"] == "image/tiff"
