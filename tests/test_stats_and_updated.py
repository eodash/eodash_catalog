import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pystac import Asset, Catalog, Collection, Extent, Item, Link, SpatialExtent, TemporalExtent
from pystac.validation import validate_dict
from shapely.geometry import Point

from eodash_catalog.endpoints import _populate_raw_source_collection
from eodash_catalog.generate_indicators import process_catalog_file
from eodash_catalog.stac_handling import load_fallback_collection_recursively
from eodash_catalog.utils import (
    STATS_EXTENSION_URI,
    Options,
    add_single_item_if_collection_empty,
    apply_collection_stats_and_updated,
)


@pytest.fixture(params=[False, True], ids=["json", "geoparquet"])
def options(tmp_path: Path, request: pytest.FixtureRequest) -> Options:
    for folder in ("collections", "indicators"):
        (tmp_path / folder).mkdir()
    return Options(
        catalogspath=str(tmp_path),
        collectionspath=str(tmp_path / "collections"),
        indicatorspath=str(tmp_path / "indicators"),
        outputpath=str(tmp_path / "build"),
        vd=False,
        ni=False,
        tn=False,
        gp=request.param,
        collections=[],
    )


def _config(path: Path, name: str, **fields: object) -> None:
    path.write_text(json.dumps({"Name": name, "Title": name, "Description": "Fixture", **fields}))


def _build(options: Options, *entries: str) -> Path:
    config = Path(options.catalogspath) / "catalog.json"
    config.write_text(json.dumps({"id": "test", "title": "Test", "description": "Fixture", "collections": entries}))
    process_catalog_file(str(config), options)
    return Path(options.outputpath) / "test"


def _load(path: Path) -> dict:
    return json.loads(path.read_text())


def _children(node: dict) -> dict[str, dict]:
    return {link["id"]: link for link in node["links"] if link["rel"] == "child"}


def _resource() -> dict:
    return {
        "Name": "GeoJSON source",
        "TimeEntries": [{"Time": f"2026-03-0{day}", "Assets": [{"Identifier": "data", "File": "https://example.com/data.json"}]} for day in (1, 2)],
    }


def _location(name: str, **overrides: object) -> dict:
    return {"Name": name, "Identifier": name, "Point": [0, 0], "Country": "AT", **overrides}


def test_catalog_links_and_counts(options: Options):
    collections = Path(options.collectionspath)
    _config(collections / "flat.json", "flat", Resources=[_resource()])
    _config(collections / "empty.json", "empty", Resources=[{"Name": "Collection-only"}])
    _config(
        collections / "places.json",
        "places",
        LastUpdated="2026-04-02T08:30:00+02:00",
        Locations=[_location("one", LastUpdated="2026-04-03"), _location("two")],
        Resources=[_resource()],
    )
    # Exercise PyYAML's native date deserialization.
    (Path(options.indicatorspath) / "group.yaml").write_text(
        "Name: group\nTitle: Group\nDescription: Fixture\nLastUpdated: 2026-04-01\nCollections: [flat, empty, places]\n"
    )
    root = _build(options, "group", "empty")
    links = _children(_load(root / "catalog.json"))
    assert links["empty"]["eodash:stats"] == {"empty": {"items": 0}}
    assert "updated" not in links["empty"]
    assert links["group"]["updated"] == "2026-04-01T00:00:00Z"
    assert links["group"]["eodash:stats"] == {
        "flat": {"items": 2, "updated": "2026-04-01T00:00:00Z"},
        "empty": {"items": 0, "updated": "2026-04-01T00:00:00Z"},
        "places": {
            "items": 4,
            "updated": "2026-04-02T06:30:00Z",
            "locations": {"one": {"items": 2, "updated": "2026-04-03T00:00:00Z"}, "two": {"items": 2, "updated": "2026-04-02T06:30:00Z"}},
        },
    }
    for relative, count, children in [("group", 6, 3), ("group/places", 4, 2), ("group/places/one", 2, 0), ("empty/empty", 0, 0)]:
        node = _load(root / relative / "collection.json")
        assert node["stac_extensions"].count(STATS_EXTENSION_URI) == 1
        assert node["stats:items"] == {"count": count}
        if children:
            assert node["stats:collections"] == {"count": children}
        else:
            assert "stats:collections" not in node
        # PySTAC bundles the STAC core schemas. Extension shape is checked above.
        validate_dict(node, extensions=[])
    node = _load(root / "empty/empty/collection.json")
    assert "updated" not in node
    assert any(link["rel"] == "item" for link in node["links"]) == (not options.gp)
    assert _children(_load(root / "group/places/collection.json"))["one"]["updated"] == "2026-04-03T00:00:00Z"


def test_subcollection_locations_promoted_with_dates_and_counts(options: Options):
    collections = Path(options.collectionspath)
    _config(collections / "flat.json", "flat", Resources=[_resource()])
    _config(collections / "many.json", "many", Resources=[_resource()], Locations=[_location("site")])
    _config(
        collections / "parent.json",
        "parent",
        Subcollections=[
            {"Collection": "flat", "Identifier": "flat", "Name": "Flat", "Country": "AT", "Point": [0, 0], "LastUpdated": "2026-04-04"},
            {"Collection": "many", "Identifier": "many", "LastUpdated": "2026-04-05"},
        ],
    )
    root = _build(options, "parent")
    link = _children(_load(root / "catalog.json"))["parent"]
    assert link["updated"] == "2026-04-05T00:00:00Z"
    assert link["eodash:stats"] == {
        "parent": {
            "items": 4,
            "updated": "2026-04-05T00:00:00Z",
            "locations": {"flat": {"items": 2, "updated": "2026-04-04T00:00:00Z"}, "site": {"items": 2, "updated": "2026-04-05T00:00:00Z"}},
        }
    }
    published = Catalog.from_file(str(root / "catalog.json"))
    parent = published.get_child("parent").get_child("parent")
    site = parent.get_child("site")
    assert site.get_parent().get_self_href() == parent.get_self_href()
    if options.gp:
        assert pq.ParquetFile(site.assets["geoparquet"].get_absolute_href()).metadata.num_rows == 2


def _collection(name: str) -> Collection:
    return Collection(name, "Fixture", Extent(SpatialExtent([[-180, -90, 180, 90]]), TemporalExtent([[None, None]])))


def test_rollup_includes_direct_items_and_does_not_date_undated_siblings():
    parent = _collection("tiles")
    parent.add_item(Item("vector-tile", None, None, datetime(2026, 4, 5, tzinfo=timezone.utc), {}))
    dated = _collection("dated")
    dated.extra_fields["updated"] = "2026-04-04T22:30:00-03:00"
    parent.add_child(dated)
    undated = _collection("undated")
    parent.add_child(undated)

    assert apply_collection_stats_and_updated(parent) == 1
    assert parent.extra_fields["updated"] == "2026-04-05T01:30:00Z"
    assert undated.extra_fields["stats:items"] == {"count": 0}
    assert "updated" not in undated.extra_fields


def _parquet() -> bytes:
    now = datetime(2026, 4, 5, tzinfo=timezone.utc)
    with pa.BufferOutputStream() as stream:
        pq.write_table(pa.table({"datetime": [now, now], "geometry": [Point(0, 0).wkb] * 2}), stream)
        return stream.getvalue().to_pybytes()


def test_parquet_source_rows_counted(options: Options, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("eodash_catalog.endpoints.requests.get", lambda url: SimpleNamespace(status_code=200, content=_parquet()))
    collection = _collection("remote")
    _populate_raw_source_collection(collection, {"id": "test"}, {"ParquetSource": "https://example.com/items.parquet"}, "remote", options)
    assert apply_collection_stats_and_updated(collection) == 2


def test_fallback_counts_recovered_items_without_counting_placeholders(options: Options, monkeypatch: pytest.MonkeyPatch):
    base = "https://example.com/"
    parent = _collection("parent")
    parent.add_asset("geoparquet", Asset("items.parquet"))
    parent.extra_fields["stats:items"] = {"count": 100}  # Stale published total must not be added to child counts.
    parent.add_link(Link("child", "child/collection.json"))
    child = _collection("child")
    child.add_link(Link("item", "real.json"))
    child.add_link(Link("item", "dummy.json"))
    placeholder_collection = _collection("dummy")
    add_single_item_if_collection_empty({}, placeholder_collection)
    placeholder = next(placeholder_collection.get_items())
    real = Item("real", None, None, datetime(2026, 4, 5, tzinfo=timezone.utc), {})
    payloads = {
        f"{base}collection.json": parent.to_dict,
        f"{base}child/collection.json": child.to_dict,
        f"{base}child/real.json": real.to_dict,
        f"{base}child/dummy.json": placeholder.to_dict,
    }
    monkeypatch.setattr(
        "eodash_catalog.stac_handling.requests.get",
        lambda url, timeout: SimpleNamespace(status_code=200, content=_parquet())
        if url.endswith(".parquet")
        else SimpleNamespace(status_code=200, json=payloads[url]),
    )
    recovered = load_fallback_collection_recursively(f"{base}collection.json", {"id": "test"}, options, "parent")
    assert apply_collection_stats_and_updated(recovered) == 3
    assert recovered.get_child("child").extra_fields["stats:items"] == {"count": 1}
