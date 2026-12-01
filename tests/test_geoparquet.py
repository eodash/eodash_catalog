import json
import os
import shutil
from datetime import datetime, timezone
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import stac_geoparquet as stac_gp
from pystac import Collection, Extent, SpatialExtent, TemporalExtent
from shapely.geometry import Point

from eodash_catalog.endpoints import _populate_raw_source_collection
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


def test_remote_geoparquet_mirror_omits_file_size(monkeypatch: pytest.MonkeyPatch):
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

    _populate_raw_source_collection(collection, {"id": "test"}, {"ParquetSource": href}, "remote", options)

    asset = collection.to_dict()["assets"]["geoparquet"]
    assert asset["href"] == href
    assert asset["type"] == "application/vnd.apache.parquet"
    assert asset["roles"] == ["collection-mirror"]
    assert "file:size" not in asset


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
