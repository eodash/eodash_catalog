import io
import os
import uuid
from datetime import datetime, timedelta, timezone
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation
from math import isfinite
from urllib.parse import parse_qs, urljoin, urlparse

import pyarrow.parquet as pq
import requests
import spdx_lookup as lookup
import zarr
from pystac import (
    Asset,
    Catalog,
    Collection,
    Extent,
    Item,
    Link,
    Provider,
    RelType,
    SpatialExtent,
    TemporalExtent,
)
from pystac.extensions.file import FileExtension
from pystac.utils import datetime_to_str
from structlog import get_logger
from zarr.storage import FsspecStore

from eodash_catalog.colormaps import (
    MARINE_COLORMAPS,
    VEDA_COLORMAPS,
    XCUBE_COLORMAPS,
)
from eodash_catalog.sh_endpoint import build_sh_wms_url
from eodash_catalog.utils import (
    Options,
    convert_layers_config_to_assets_configs,
    format_datetime_to_isostring_zulu,
    generateDatetimesFromInterval,
    get_full_url,
    make_intervals,
    normalize_last_updated,
    parse_datestring_to_tz_aware_datetime,
    read_config_file,
    set_direct_item_count,
)

LOGGER = get_logger(__name__)

DEFAULT_GEODB_FORM = "https://raw.githubusercontent.com/eurodatacube/eodash-assets/refs/heads/main/defaults/geodb_form.json"


def get_or_create_collection(
    catalog: Catalog,
    collection_id: str,
    collection_config: dict,
    catalog_config: dict,
    endpoint_config: dict,
) -> Collection:
    # Check if collection already in catalog
    for collection in catalog.get_collections():
        if collection.id == collection_id:
            return collection
    # If none found create a new one
    spatial_extent = endpoint_config.get("OverwriteBBox", [-180.0, -90.0, 180.0, 90.0])

    spatial_extent = SpatialExtent(
        [
            spatial_extent,
        ]
    )
    temporal_extent = TemporalExtent([[datetime.now(tz=timezone.utc), None]])
    if endpoint_config:
        times_datetimes = get_collection_datetimes_from_config(endpoint_config)
        if len(times_datetimes) > 0:
            temporal_extent = TemporalExtent([[times_datetimes[0], times_datetimes[-1]]])

    extent = Extent(spatial=spatial_extent, temporal=temporal_extent)
    description = ""
    # Check if description is link to markdown file
    if collection_config.get("Description"):
        description = collection_config["Description"]
        if description.endswith((".md", ".MD")):
            if description.startswith("http"):
                # if full absolute path is defined
                response = requests.get(description)
                if response.status_code == 200:
                    description = response.text
                elif collection_config.get("Subtitle"):
                    LOGGER.warn("Markdown file could not be fetched")
                    description = collection_config["Subtitle"]
            else:
                # relative path to assets was given
                response = requests.get(f"{catalog_config['assets_endpoint']}/{description}")
                if response.status_code == 200:
                    description = response.text
                elif collection_config.get("Subtitle"):
                    LOGGER.warn("Markdown file could not be fetched")
                    description = collection_config["Subtitle"]
    elif collection_config.get("Subtitle"):
        # Try to use at least subtitle to fill some information
        description = collection_config["Subtitle"]

    collection = Collection(
        id=collection_id,
        title=collection_config["Title"],
        description=description,
        extent=extent,
    )
    return collection


def create_service_link(endpoint_config: dict, catalog_config: dict, location_id: str | None = None) -> Link:
    extra_fields = {
        "id": endpoint_config["Identifier"],
        "method": endpoint_config.get("Method", "GET"),
    }
    if endpoint_config.get("Title"):
        extra_fields["title"] = endpoint_config["Title"]
    if endpoint_config.get("EndPoint"):
        extra_fields["endpoint"] = endpoint_config["EndPoint"]
    if endpoint_config.get("Body"):
        extra_fields["body"] = get_full_url(endpoint_config["Body"], catalog_config)
    if endpoint_config.get("Flatstyle"):
        # either a string
        if isinstance(endpoint_config["Flatstyle"], str):
            # update URL if needed
            extra_fields["eox:flatstyle"] = get_full_url(endpoint_config["Flatstyle"], catalog_config)
        elif isinstance(endpoint_config["Flatstyle"], list):
            # or a list of objects - update URL if needed
            extra_fields["eox:flatstyle"] = []
            for flatstyle_config in endpoint_config["Flatstyle"]:
                flatstyle_obj = {
                    "id": flatstyle_config.get("Identifier"),
                    "url": get_full_url(flatstyle_config.get("Url"), catalog_config),
                }
                extra_fields["eox:flatstyle"].append(flatstyle_obj)
        else:
            LOGGER.warn("Flatstyle is invalid type", endpoint_config["Flatstyle"])
    url = endpoint_config["Url"]
    if location_id:
        url = url.replace("{{feature}}", location_id)
    sl = Link(
        rel="service",
        target=url,
        media_type=endpoint_config["Type"],
        extra_fields=extra_fields,
    )
    return sl


def infer_raster_range(values: object, *, log_scale: bool = False) -> dict | None:
    """Build a single slider in raw raster units, or decline an unsupported range."""
    if not isinstance(values, list | tuple) or len(values) != 2:
        return None
    if any(isinstance(value, bool) or not isinstance(value, int | float | str) for value in values):
        return None
    try:
        vmin, vmax = (Decimal(str(value)) for value in values)
    except InvalidOperation:
        return None
    if not all(value.is_finite() and isfinite(float(value)) for value in (vmin, vmax)):
        return None
    if float(vmin) >= float(vmax) or (log_scale and float(vmin) <= 0):
        return None

    padding = (vmax - vmin) / 4
    lower = vmin if vmin == 0 else vmin - padding
    upper = vmax if vmax == 0 else vmax + padding
    if log_scale and lower <= 0:
        lower = vmin / 2

    target = (upper - lower) / 150
    power = Decimal(1).scaleb(target.adjusted())
    step = min((factor * power for factor in (1, 2, 5, 10)), key=lambda candidate: abs(candidate - target))
    minimum = (lower / step).to_integral_value(rounding=ROUND_FLOOR) * step
    maximum = (upper / step).to_integral_value(rounding=ROUND_CEILING) * step
    if log_scale and float(minimum) <= 0:
        minimum = lower if float(lower) > 0 else vmin

    step_number = float(step)
    min_number, max_number = float(minimum), float(maximum)
    if step_number <= 0 or not isfinite(max_number - min_number):
        return None
    return {
        "type": "object",
        "title": "Value Range",
        "format": "minmax",
        "properties": {
            "vmin": {"type": "number", "format": "range", "minimum": min_number, "default": float(vmin), "step": step_number},
            "vmax": {"type": "number", "format": "range", "maximum": max_number, "default": float(vmax), "step": step_number},
        },
    }


def add_raster_range(schema: dict, values: object, endpoint_config: dict, *, log_scale: bool = False) -> bool:
    slider = infer_raster_range(values, log_scale=log_scale)
    if slider is None:
        LOGGER.warning("Cannot infer a single raster range; omitting the range control")
        return False

    schema["jsonform"]["properties"]["vminmax"] = slider
    schema["legend"]["domainProperties"] = ["vmin", "vmax"]
    if (configured_multiplier := endpoint_config.get("DisplayUnitMultiplier")) is not None:
        try:
            multiplier = float(configured_multiplier) if not isinstance(configured_multiplier, bool) else 0
        except (TypeError, ValueError, OverflowError):
            multiplier = 0
        if isfinite(multiplier) and multiplier > 0:
            slider["options"] = {"displayUnitMultiplier": multiplier}
            schema["legend"]["displayUnitMultiplier"] = multiplier
        else:
            LOGGER.warning("Ignoring invalid raster DisplayUnitMultiplier; expected a finite positive number")
    return True


def get_enum_titles(values: list[str]) -> list[str]:
    titles = []
    for v in values:
        try:
            titles.append(f"{float(v):.1f}")
        except (ValueError, TypeError):
            titles.append(str(v))
    return titles


def process_elevation_entries(entries: list[str]) -> tuple[list[str], str | None]:
    """Sorts string numerical entries based on sign rules without precision loss,

    returning the sorted string list and context-specific default string value.
    """
    if not entries:
        return [], None

    # Check sign conditions using Decimal for accuracy
    all_negative = all(Decimal(x) < 0 for x in entries)
    all_positive = all(Decimal(x) > 0 for x in entries)

    if all_negative:
        # Depth: Smallest depth (-1.0) to highest depth (-50.000) -> Descending
        sorted_list = sorted(entries, key=Decimal, reverse=True)
        default_val = sorted_list[0]  # Highest numerical value

    elif all_positive:
        # Elevation: Lowest elevation to highest elevation -> Ascending
        sorted_list = sorted(entries, key=Decimal)
        default_val = sorted_list[0]  # Lowest numerical value

    else:
        # Mixed: Smallest to highest -> Ascending
        sorted_list = sorted(entries, key=Decimal)
        default_val = min(entries, key=lambda x: abs(Decimal(x)))  # Closest to 0

    return sorted_list, default_val


def generate_rasterform(endpoint_config: dict) -> dict:
    schema = {"jsonform": {"type": "object", "properties": {}}}
    unit = endpoint_config.get("Unit")
    title = unit if unit else "Value Range"

    schema["legend"] = {
        "title": title,
        "scaleType": "continuous",
    }

    name = endpoint_config.get("Name")
    if not name:
        name = endpoint_config.get("protocol", "").upper()

    rescale = endpoint_config.get("Rescale")
    has_rescale_slider = name in {"VEDA", "xcube"} and rescale is not None and add_raster_range(schema, rescale, endpoint_config)
    if name == "VEDA" and has_rescale_slider:
        schema["jsonform"]["properties"]["rescale"] = {
            "type": "string",
            "template": "{{vminmax.vmin}},{{vminmax.vmax}}",
            "watch": {"vminmax": "vminmax"},
            "options": {"hidden": True},
        }
        schema["jsonform"]["required"] = ["vminmax"]

    if name == "VEDA":
        if endpoint_config.get("ColormapName"):
            current_cmap = endpoint_config["ColormapName"]
            veda_enums = list(VEDA_COLORMAPS)
            if current_cmap not in veda_enums:
                veda_enums.append(current_cmap)
            schema["jsonform"]["properties"]["colormap_name"] = {
                "type": "string",
                "title": "Colormap",
                "default": current_cmap,
                "enum": veda_enums,
            }
            schema["legend"]["rangeProperty"] = "colormap_name"
    elif name == "xcube":
        if endpoint_config.get("ColormapName"):
            schema["jsonform"]["properties"]["cbar"] = {
                "type": "string",
                "title": "Colormap",
                "default": endpoint_config["ColormapName"],
                "enum": XCUBE_COLORMAPS,
            }
            schema["legend"]["rangeProperty"] = "cbar"
    elif name == "marinedatastore":
        style_str = endpoint_config.get("Dimensions", {}).get("style")
        params = {}
        if style_str:
            for part in style_str.split(","):
                if ":" in part:
                    k, v = part.split(":", 1)
                    params[k] = v
                elif "=" in part:
                    k, v = part.split("=", 1)
                    params[k] = v
                else:
                    params[part] = True

        log_scale = bool(params.get("logScale")) or endpoint_config.get("LogScale") == "true"
        style_range = params.get("range")
        values = style_range.split("/") if isinstance(style_range, str) else endpoint_config.get("ScientificRange", (0.0, 1.0))

        schema["jsonform"]["required"] = ["cmap"]
        schema["jsonform"]["properties"]["cmap"] = {
            "type": "string",
            "title": "Colormap",
            "enum": list(MARINE_COLORMAPS),
            "default": params.get("cmap", endpoint_config.get("DefaultScientificCmap", "thermal")),
        }
        template = "cmap:{{cmap}}"
        watch = {"cmap": "cmap"}
        if add_raster_range(schema, values, endpoint_config, log_scale=log_scale):
            schema["jsonform"]["required"].append("vminmax")
            template += ",range:{{vminmax.vmin}}/{{vminmax.vmax}}"
            watch["vminmax"] = "vminmax"
        elif isinstance(style_range, str):
            template += f",range:{style_range}"
        if params.get("noClamp"):
            schema["jsonform"]["properties"]["noClamp"] = {
                "type": "string",
                "title": "Transparent outside (Min/Max)",
                "enum": [",noClamp", ""],
                "options": {"enum_titles": ["On", "Off"]},
            }
            schema["jsonform"]["required"].append("noClamp")
            template += "{{noClamp}}"
            watch["noClamp"] = "noClamp"
        if log_scale:
            schema["jsonform"]["properties"]["logScale"] = {
                "type": "string",
                "title": "Log Scale",
                "enum": [",logScale", ""],
                "options": {"enum_titles": ["Log Scale", "Linear Scale"]},
            }
            schema["jsonform"]["required"].append("logScale")
            template += "{{logScale}}"
            watch["logScale"] = "logScale"
            # statically set, dynamic legend watcher for scaleType is not implemented
            schema["legend"]["scaleType"] = "log10"
        if vectorStyle := params.get("vectorStyle"):
            schema["jsonform"]["properties"]["vectorStyle"] = {
                "type": "string",
                "title": "Vector Style",
                "enum": ["solid", "solidAndVector", "vector"],
                "default": vectorStyle,
            }
            schema["jsonform"]["required"].append("vectorStyle")
            template += ",vectorStyle:{{vectorStyle}}"
            watch["vectorStyle"] = "vectorStyle"

        if (elevations := endpoint_config.get("AvailableElevations")) and len(elevations) > 1:
            # wmts capabilities list them from largest depth to surface
            sorted_depths, default_depth = process_elevation_entries(elevations)
            schema["jsonform"]["properties"]["elevation"] = {
                "type": "string",
                "title": "Depth",
                "enum": sorted_depths,
                "default": default_depth,
                "options": {"enum_titles": get_enum_titles(sorted_depths)},
            }
            schema["jsonform"]["required"].append("elevation")

        schema["legend"]["rangeProperty"] = "cmap"

        schema["jsonform"]["properties"]["style"] = {
            "type": "string",
            "template": template,
            "watch": watch,
            "options": {"hidden": True},
        }
    return schema


def handle_rasterform_config(config: dict, catalog_config: dict) -> dict | str | None:
    rf = config.get("Rasterform")
    if rf is False:
        return None
    if rf:
        if isinstance(rf, dict):
            return rf
        if isinstance(rf, str):
            return rf if rf.startswith("http") else f"{catalog_config['assets_endpoint']}/{rf}"

    # Try auto generation if it's missing or not explicitly False
    rf_schema = generate_rasterform(config)
    if rf_schema.get("jsonform", {}).get("properties"):
        return rf_schema
    return None


def add_link_and_rasterform(
    stac_object: Collection | Item,
    link: Link,
    endpoint_config: dict,
    catalog_config: dict,
):
    if isinstance(stac_object, Collection):
        # adding rasterform to each Item would be unnecessary bloat
        # we are fine with adding this eodash-specific config on Collection
        rf = handle_rasterform_config(endpoint_config, catalog_config)
        if rf:
            stac_object.extra_fields["eodash:rasterform"] = rf
    stac_object.add_link(link)


def create_web_map_link(collection: Collection, catalog_config: dict, layer_config: dict, role: str) -> Link:
    extra_fields = {
        "roles": [role],
        "id": layer_config["id"],
    }
    media_type = layer_config.get("media_type", "image/png")
    if layer_config.get("default"):
        extra_fields["roles"].append("default")
    if layer_config.get("visible"):
        extra_fields["roles"].append("visible")
    if "visible" in layer_config and not layer_config["visible"]:
        extra_fields["roles"].append("invisible")

    match layer_config["protocol"].lower():
        case "wms":
            # handle wms special config options
            extra_fields["wms:layers"] = layer_config["layers"]
            if layer_config.get("styles"):
                extra_fields["wms:styles"] = layer_config["styles"]
            if layer_config.get("dimensions"):
                extra_fields["wms:dimensions"] = layer_config["dimensions"]
            if layer_config.get("version"):
                extra_fields["wms:version"] = layer_config["version"]
            if layer_config.get("tilesize"):
                extra_fields["wms:tilesize"] = layer_config["tilesize"]
        case "wmts":
            extra_fields["wmts:layer"] = layer_config["layer"]
            if layer_config.get("dimensions"):
                extra_fields["wmts:dimensions"] = layer_config["dimensions"]
        case "vector-tile":
            identifier = str(uuid.uuid4())
            extra_fields["key"] = identifier
            media_type = "application/vnd.mapbox-vector-tile"
            if vector_tile_id_property := layer_config.get("idProperty"):
                extra_fields["idProperty"] = vector_tile_id_property
            if vector_tile_layers := layer_config.get("layers"):
                extra_fields["layers"] = vector_tile_layers
            if ep_st := layer_config.get("Style"):
                style_link = Link(
                    rel="style",
                    target=ep_st if ep_st.startswith("http") else f"{catalog_config['assets_endpoint']}/{ep_st}",
                    media_type="text/vector-styles",
                    extra_fields={"links:keys": [identifier]},
                )
                collection.add_link(style_link)
            add_authentication(collection, layer_config["url"], extra_fields)
        case "mapbox-style-document":
            media_type = "application/json"
            if vector_tile_apply_options := layer_config.get("applyOptions"):
                extra_fields["applyOptions"] = vector_tile_apply_options
            add_authentication(collection, layer_config["url"], extra_fields)
    if layer_config.get("Attribution"):
        extra_fields["attribution"] = layer_config["Attribution"]

    wml = Link(
        rel=layer_config["protocol"],
        target=layer_config["url"],
        media_type=media_type,
        title=layer_config.get("name", layer_config["id"]),
        extra_fields=extra_fields,
    )
    add_projection_info(layer_config, wml)
    rf = handle_rasterform_config(layer_config, catalog_config)
    if rf:
        wml.extra_fields["eodash:rasterform"] = rf
    if "Colorlegend" in layer_config:
        wml.extra_fields["eox:colorlegend"] = layer_config["Colorlegend"]
    return wml


def _read_geozarr_time_extent(base_url: str, path: str, attrs: dict) -> list[str] | None:
    """Read a one-dimensional, CF-encoded time coordinate without loading raster variables."""
    units, separator, reference = str(attrs.get("units", "")).partition(" since ")
    unit = units.strip().lower().removesuffix("s") + "s"
    if not separator or unit not in {"days", "hours", "minutes", "seconds", "milliseconds", "microseconds"}:
        return None
    if attrs.get("calendar", "standard") not in {"standard", "gregorian", "proleptic_gregorian"}:
        return None

    try:
        origin = parse_datestring_to_tz_aware_datetime(reference.strip())
        store = FsspecStore.from_url(base_url, read_only=True, storage_options={"timeout": 15})
        coordinate = zarr.open_array(store, path=path, mode="r", zarr_format=3)
        missing = (attrs.get("_FillValue"), attrs.get("missing_value"))
        offsets = [value for value in coordinate[:].tolist() if isfinite(value) and value not in missing]
        if offsets:
            return [datetime_to_str((origin + timedelta(**{unit: offset})).astimezone(timezone.utc)) for offset in (min(offsets), max(offsets))]
    except Exception as exc:
        LOGGER.warning(f"Failed to read GeoZarr time coordinate {path} from {base_url}: {exc}")
    return None


def extract_geozarr_metadata(
    zarr_url: str,
    configured_bands: list[str] | None = None,
) -> dict:
    """Inspect a GeoZarr (Zarr v3) store's consolidated metadata to extract bands and STAC datacube fields."""
    base_url = zarr_url.rstrip("/")
    if base_url.endswith("/zarr.json"):
        base_url = base_url[: -len("/zarr.json")]

    root_attrs: dict = {}
    metadata: dict = {}
    zarr_format = None

    try:
        res = requests.get(f"{base_url}/zarr.json", timeout=15)
        if res.status_code == 200:
            z3_json = res.json()
            zarr_format = z3_json.get("zarr_format")
            root_attrs = z3_json.get("attributes", {})
            metadata = z3_json.get("consolidated_metadata", {}).get("metadata", {}) or z3_json.get("metadata", {})
    except Exception as exc:
        LOGGER.warning(f"Failed to fetch GeoZarr metadata from {zarr_url}: {exc}")

    spatial_dims = root_attrs.get("spatial:dimensions")
    y_dim = spatial_dims[0] if isinstance(spatial_dims, list) and len(spatial_dims) == 2 else None
    x_dim = spatial_dims[1] if isinstance(spatial_dims, list) and len(spatial_dims) == 2 else None

    discovered_vars: dict[str, dict] = {}
    dim_attrs: dict[str, dict] = {}
    dim_paths: dict[str, str] = {}

    for key, val in metadata.items():
        if not isinstance(val, dict) or val.get("node_type") != "array":
            continue

        base_path = key[: -len("/zarr.json")] if key.endswith("/zarr.json") else key
        parts = [p for p in base_path.split("/") if p]
        non_numeric_parts = [p for p in parts if not p.isdigit()]
        if not non_numeric_parts:
            continue
        var_name = non_numeric_parts[-1]

        attrs: dict = val.get("attributes", {}) or {}
        shape = val.get("shape")
        dimensions = val.get("dimension_names")

        # Scalar/1D arrays are coordinate or grid-mapping arrays in GeoZarr
        if not isinstance(shape, list) or len(shape) <= 1:
            if attrs and var_name not in dim_attrs:
                dim_attrs[var_name] = attrs
            if shape and dimensions == [var_name]:
                dim_paths.setdefault(var_name, base_path)
            continue
        if not isinstance(dimensions, list) or len(dimensions) <= 1:
            continue
        # Skip 2D auxiliary coordinate grids (e.g. curvilinear latitude/longitude)
        if attrs.get("standard_name") in ("latitude", "longitude") and var_name in ("latitude", "longitude"):
            continue

        description = attrs.get("long_name") or attrs.get("standard_name") or attrs.get("description") or var_name
        unit = attrs.get("units")

        if var_name not in discovered_vars:
            discovered_vars[var_name] = {
                "name": var_name,
                "description": description,
                "unit": unit,
                "dimensions": dimensions,
            }
        else:
            existing = discovered_vars[var_name]
            if description != var_name and existing["description"] == var_name:
                existing["description"] = description
            if unit and not existing["unit"]:
                existing["unit"] = unit

    selected_names = list(configured_bands) if configured_bands else list(discovered_vars.keys())
    bands = []
    cube_variables = {}
    used_dims: list[str] = []

    for name in selected_names:
        info = discovered_vars.get(name)
        band_entry: dict = {"name": name}
        if info:
            if info.get("description"):
                band_entry["description"] = info["description"]
            if info.get("unit"):
                band_entry["unit"] = info["unit"]
            var_entry: dict = {
                "type": "data",
                "dimensions": info.get("dimensions") or [],
            }
            if info.get("unit"):
                var_entry["unit"] = info["unit"]
            if info.get("description"):
                var_entry["description"] = info["description"]
            cube_variables[name] = var_entry
            for d in var_entry["dimensions"]:
                if d not in used_dims:
                    used_dims.append(d)
        bands.append(band_entry)

    cube_dimensions: dict[str, dict] = {}
    spatial_bbox = root_attrs.get("spatial:bbox")
    for d in used_dims:
        d_attrs = dim_attrs.get(d, {})
        if d == x_dim or (not x_dim and d.lower() in ("x", "lon", "longitude")):
            dim_obj: dict = {"type": "spatial", "axis": "x"}
            if isinstance(spatial_bbox, list) and len(spatial_bbox) >= 4:
                dim_obj["extent"] = [spatial_bbox[0], spatial_bbox[2]]
            cube_dimensions[d] = dim_obj
        elif d == y_dim or (not y_dim and d.lower() in ("y", "lat", "latitude")):
            dim_obj = {"type": "spatial", "axis": "y"}
            if isinstance(spatial_bbox, list) and len(spatial_bbox) >= 4:
                dim_obj["extent"] = [spatial_bbox[1], spatial_bbox[3]]
            cube_dimensions[d] = dim_obj
        elif d.lower() == "time" or " since " in str(d_attrs.get("units", "")):
            dim_obj = {"type": "temporal"}
            if d_attrs.get("units"):
                dim_obj["unit"] = d_attrs["units"]
            if zarr_format == 3 and (path := dim_paths.get(d)) and (extent := _read_geozarr_time_extent(base_url, path, d_attrs)):
                dim_obj["extent"] = extent
            cube_dimensions[d] = dim_obj
        else:
            dim_obj = {"type": "vertical" if d.lower() in ("depth", "height", "level", "elevation", "pressure") else "other"}
            if d_attrs.get("units"):
                dim_obj["unit"] = d_attrs["units"]
            if d_attrs.get("long_name"):
                dim_obj["description"] = d_attrs["long_name"]
            cube_dimensions[d] = dim_obj

    result: dict = {}
    if bands:
        result["bands"] = bands
    if cube_dimensions:
        result["cube:dimensions"] = cube_dimensions
    if cube_variables:
        result["cube:variables"] = cube_variables
    if proj_code := root_attrs.get("proj:code"):
        result["proj:code"] = proj_code
    return result


def add_raw_assets(time_entry: dict, endpoint_config: dict, catalog_config: dict, role: str):
    assets = {}
    style_link = None
    media_type = "application/geo+json"
    style_type = "text/vector-styles"
    extra_fields_asset = {}
    roles = [role]
    if endpoint_config.get("visible"):
        roles.append("visible")
    if "visible" in endpoint_config and not endpoint_config["visible"]:
        roles.append("invisible")

    if endpoint_config.get("Attribution"):
        extra_fields_asset["attribution"] = endpoint_config["Attribution"]
    if endpoint_config.get("Colorlegend"):
        extra_fields_asset["eox:colorlegend"] = endpoint_config["Colorlegend"]

    if endpoint_config["Name"] == "COG source":
        style_type = "text/cog-styles"
        media_type = "image/tiff"
    if endpoint_config["Name"] == "FlatGeobuf source":
        media_type = "application/vnd.flatgeobuf"
    if endpoint_config["Name"] == "GeoZarr source":
        style_type = "text/zarr-styles"
        media_type = "application/vnd.zarr"
    for a in time_entry["Assets"]:
        asset_extra_fields = dict(extra_fields_asset)
        if endpoint_config["Name"] == "GeoZarr source":
            configured_bands = a.get("Bands") or endpoint_config.get("Bands")
            zarr_meta = extract_geozarr_metadata(a["File"], configured_bands)
            for key in ("bands", "cube:dimensions", "cube:variables"):
                if key in zarr_meta:
                    asset_extra_fields[key] = zarr_meta[key]
            if "proj:code" in zarr_meta and not endpoint_config.get("DataProjection"):
                asset_extra_fields["proj:code"] = zarr_meta["proj:code"]
        asset = Asset(
            href=a["File"],
            title=a.get("Title", a["Identifier"]),
            roles=roles,
            media_type=media_type,
            extra_fields=asset_extra_fields,
        )
        add_projection_info(endpoint_config, asset)
        assets[a["Identifier"]] = asset
    if ep_st := endpoint_config.get("Style"):
        style_link = Link(
            rel="style",
            target=ep_st if ep_st.startswith("http") else f"{catalog_config['assets_endpoint']}/{ep_st}",
            media_type=style_type,
            extra_fields={
                "asset:keys": list(assets),
            },
        )
    return assets, style_link


def add_example_info(
    stac_object: Collection | Catalog,
    collection_config: dict,
    endpoint_config: dict,
    catalog_config: dict,
) -> None:
    if collection_config.get("Services"):
        for service in collection_config["Services"]:
            if service["Name"] == "Statistical API":
                service_type = service.get("Type", "byoc")
                stac_object.add_link(
                    Link(
                        rel="example",
                        target="{}/{}".format(catalog_config["assets_endpoint"], service["Script"]),
                        title="evalscript",
                        media_type="application/javascript",
                        extra_fields={
                            "example:language": "JavaScript",
                            "dataId": "{}-{}".format(service_type, service["CollectionId"]),
                        },
                    )
                )
            if service["Name"] == "EOxHub Notebook":
                # TODO: we need to consider if we can improve information added
                stac_object.add_link(
                    Link(
                        rel="example",
                        target=service["Url"],
                        title=service.get("Title", service.get("Name")),
                        media_type="application/x-ipynb+json",
                        extra_fields={
                            "example:language": "Jupyter Notebook",
                            "example:container": True,
                        },
                    )
                )


def add_collection_information(
    catalog_config: dict,
    collection: Collection,
    collection_config: dict,
    is_root_collection: bool = False,
) -> None:
    # Add metadata information
    # Check license identifier
    if collection_config.get("License"):
        # Check if list was provided
        if isinstance(collection_config["License"], list):
            if len(collection_config["License"]) == 1:
                collection.license = "proprietary"
                link = Link(
                    rel="license",
                    target=collection_config["License"][0]["Url"],
                    media_type=(collection_config["License"][0].get("Type", "text/html")),
                )
                if collection_config["License"][0].get("Title"):
                    link.title = collection_config["License"][0]["Title"]
                collection.links.append(link)
            elif len(collection_config["License"]) > 1:
                collection.license = "various"
                for license_entry in collection_config["License"]:
                    link = Link(
                        rel="license",
                        target=license_entry["Url"],
                        media_type=license_entry.get("Type", "text/html"),
                    )
                    if license_entry.get("Title"):
                        link.title = license_entry["Title"]
                    collection.links.append(link)
        else:
            license_data = lookup.by_id(collection_config["License"])
            if license_data is not None:
                collection.license = license_data.id
                if license_data.sources:
                    # add links to licenses
                    for source in license_data.sources:
                        collection.links.append(
                            Link(
                                rel="license",
                                target=source,
                                media_type="text/html",
                            )
                        )
            else:
                # fallback to proprietary
                LOGGER.warn("License could not be parsed, falling back to proprietary")
                collection.license = "proprietary"
    else:
        pass

    if collection_config.get("Provider"):
        try:
            collection.providers = [
                Provider(
                    # convert information to lower case
                    **{k.lower(): v for k, v in provider.items()}
                )
                for provider in collection_config["Provider"]
            ]
        except Exception:
            LOGGER.warn(f"Issue creating provider information for collection: {collection.id}")

    if collection_config.get("Citation"):
        if collection_config["Citation"].get("DOI"):
            collection.extra_fields["sci:doi"] = collection_config["Citation"]["DOI"]
        if collection_config["Citation"].get("Citation"):
            collection.extra_fields["sci:citation"] = collection_config["Citation"]["Citation"]
        if collection_config["Citation"].get("Publication"):
            collection.extra_fields["sci:publications"] = [
                # convert keys to lower case
                {k.lower(): v for k, v in publication.items()}
                for publication in collection_config["Citation"]["Publication"]
            ]

    if collection_config.get("Subtitle"):
        collection.extra_fields["subtitle"] = collection_config["Subtitle"]

    if collection_config.get("ShortDescription"):
        collection.extra_fields["shortdescription"] = collection_config["ShortDescription"]

    if collection_config.get("Legend"):
        collection.add_asset(
            "legend",
            Asset(
                href=f"{catalog_config['assets_endpoint']}/{collection_config['Legend']}",
                media_type="image/png",
                roles=["metadata"],
            ),
        )
    if colorlegend := collection_config.get("Colorlegend"):
        collection.extra_fields["eox:colorlegend"] = colorlegend
    if stories := collection_config.get("Stories"):
        for story in stories:
            stories_endpoint_config = catalog_config.get("stories_endpoint", {})
            if story_id := story.get("Id"):
                # only story ID defined, then use it to create raw link and rendered link
                story_url = (stories_endpoint_config["rendered_url"]).replace("{id}", story_id)
                suffix = "" if story_id.endswith(".md") or story_id.endswith(".MD") else ".md"
                story_raw_url = f"{stories_endpoint_config['raw_url']}/{story_id}{suffix}"
            else:
                # Url was inserted, treat it as rendered URL
                # try to extract story ID from it to create raw markdown URL
                story_url = story.get("Url")
                parsed_url = urlparse(story_url)
                # check if it is URL with a query parameter id=story-identifier
                if parsed_url.query and len(parse_qs(parsed_url.query).get("id")) > 0:
                    story_id = parse_qs(parsed_url.query).get("id")[0]
                else:
                    story_id = parsed_url.path.rsplit("/")[-1].replace(".md", "").replace(".MD", "")
                story_raw_url = f"{stories_endpoint_config['raw_url']}/{story_id}.md"
            # store alternate URL so that both rendered story URL and raw markdown url can be linked
            extra_fields = {
                "alternate": {
                    "raw": {
                        "href": story_raw_url,
                        "description": "Raw markdown content of the story",
                        "alternate:name": "raw story markdown",
                    }
                },
                "alternate:name": "rendered story page",
            }
            asset = Asset(
                title=story.get("Name"),
                href=story_url,
                media_type="text/markdown",
                roles=["metadata", "story"],
                description="Rendered page of the story",
                extra_fields=extra_fields,
            )
            if stories_additional_stac_property := stories_endpoint_config.get("additional_stac_property", "eodash:narratives"):
                # copy assets to root level to be in a special category in eodash stacinfo
                if stories_additional_stac_property not in collection.extra_fields:
                    collection.extra_fields[stories_additional_stac_property] = {}
                root_level_asset = asset.to_dict()
                del root_level_asset["description"]
                collection.extra_fields[stories_additional_stac_property][story_id] = root_level_asset

            collection.add_asset(story_id, asset)
            alternate_extension = "https://stac-extensions.github.io/alternate-assets/v1.2.0/schema.json"
            if alternate_extension not in collection.stac_extensions:
                collection.stac_extensions.append(alternate_extension)
    if collection_config.get("Image"):
        # Check if absolute URL or relative path
        if collection_config["Image"].startswith("http"):
            image_url = collection_config["Image"]
        else:
            image_url = f"{catalog_config['assets_endpoint']}/{collection_config['Image']}"
        collection.add_asset(
            "thumbnail",
            Asset(
                href=image_url,
                media_type="image/png",
                roles=["thumbnail"],
            ),
        )
        # Bubble up thumbnail to extra fields
        collection.extra_fields["thumbnail"] = image_url
    # Add extra fields to collection if available
    add_extra_fields(collection, collection_config, is_root_collection)

    if collection_config.get("References"):
        generic_counter = 1
        for ref in collection_config["References"]:
            if ref.get("Key"):
                key = ref["Key"]
            else:
                key = f"reference_{generic_counter}"
                generic_counter = generic_counter + 1
            collection.add_asset(
                key,
                Asset(
                    href=ref["Url"],
                    title=ref["Name"],
                    media_type=ref.get("MediaType", "text/html"),
                    roles=["metadata"],
                ),
            )


def add_process_info(collection: Collection, catalog_config: dict, collection_config: dict) -> None:
    if any(collection_config.get(key) for key in ["Locations", "Subcollections"]):
        # add the generic geodb-like selection process on the root collection instead of Processes
        geodb_form = catalog_config.get("geodb_default_form", DEFAULT_GEODB_FORM)
        collection.extra_fields["eodash:jsonform"] = get_full_url(geodb_form, catalog_config)
        # link a process definition for getting a collection with {{feature}} placeholder
        sl = Link(
            rel="service",
            target="./" + collection.id + "/{{feature}}/collection.json",
            media_type="application/json; profile=collection",
            extra_fields={
                "id": "locations",
                "method": "GET",
                "type": "application/json; profile=collection",
                "endpoint": "STAC",
            },
        )
        collection.add_link(sl)
        has_geodb = any(item.get("Name") == "GeoDB" for item in collection_config.get("Resources", []))
        # adding additional service links
        if has_geodb and collection_config.get("Process", {}).get("EndPoints"):
            for endpoint in collection_config["Process"]["EndPoints"]:
                collection.add_link(create_service_link(endpoint, catalog_config))

        # for geodb collections now based on locations, we want to make sure
        # also manually defined processes are added to the collection
        if has_geodb and collection_config.get("Process", {}).get("VegaDefinition"):
            collection.extra_fields["eodash:vegadefinition"] = get_full_url(collection_config["Process"]["VegaDefinition"], catalog_config)
    # elif is intentional for cases when Process is defined on collection with Locations
    # then we want to only add it to the "children", not the root
    elif collection_config.get("Process"):
        if collection_config["Process"].get("EndPoints"):
            for endpoint in collection_config["Process"]["EndPoints"]:
                collection.add_link(create_service_link(endpoint, catalog_config))
        if collection_config["Process"].get("JsonForm"):
            collection.extra_fields["eodash:jsonform"] = get_full_url(collection_config["Process"]["JsonForm"], catalog_config)
        if collection_config["Process"].get("VegaDefinition"):
            collection.extra_fields["eodash:vegadefinition"] = get_full_url(collection_config["Process"]["VegaDefinition"], catalog_config)
    elif collection_config.get("Resources"):
        # see if geodb resource configured use defaults if available
        for resource in collection_config["Resources"]:
            if resource["Name"] == "GeoDB":
                if catalog_config.get("geodb_default_form"):
                    collection.extra_fields["eodash:jsonform"] = get_full_url(catalog_config["geodb_default_form"], catalog_config)
                if catalog_config.get("geodb_default_vega"):
                    collection.extra_fields["eodash:vegadefinition"] = get_full_url(catalog_config["geodb_default_vega"], catalog_config)
                query_string = "?aoi_id=eq.{{feature}}&select=site_name,city,color_code,time,aoi,measurement_value,indicator_value,reference_time,eo_sensor,reference_value,input_data"  # noqa: E501
                collection.add_link(
                    Link(
                        rel="service",
                        target="{}{}_{}{}".format(
                            resource["EndPoint"],
                            resource["Database"],
                            resource["CollectionId"],
                            query_string,
                        ),
                        media_type="application/json",
                        extra_fields={
                            "method": "GET",
                            "id": resource["CollectionId"],
                        },
                    )
                )
            elif resource["Name"] == "xcube" and catalog_config.get("default_xcube_process"):
                target_url = "{}/timeseries/{}/{}?aggMethods=median".format(
                    resource["EndPoint"],
                    resource["DatacubeId"],
                    resource["Variable"],
                )
                process_endpoint_config = catalog_config["default_xcube_process"]["EndPoints"][0]
                extra_fields = {
                    "id": process_endpoint_config["Identifier"],
                    "method": process_endpoint_config.get("Method", "GET"),
                }
                extra_fields["body"] = get_full_url(process_endpoint_config["Body"], catalog_config)
                if catalog_config["default_xcube_process"].get("JsonForm"):
                    collection.extra_fields["eodash:jsonform"] = get_full_url(catalog_config["default_xcube_process"]["JsonForm"], catalog_config)
                if catalog_config["default_xcube_process"].get("VegaDefinition"):
                    collection.extra_fields["eodash:vegadefinition"] = get_full_url(
                        catalog_config["default_xcube_process"]["VegaDefinition"], catalog_config
                    )

                sl = Link(
                    rel="service",
                    target=target_url,
                    media_type=process_endpoint_config["Type"],
                    extra_fields=extra_fields,
                )
                collection.add_link(sl)


def add_process_info_child_collection(collection: Collection, catalog_config: dict, collection_config: dict, location_id: str | None) -> None:
    # in case of locations, we add the process itself on a child collection
    if collection_config.get("Process"):
        if collection_config["Process"].get("EndPoints"):
            for endpoint in collection_config["Process"]["EndPoints"]:
                link = create_service_link(endpoint, catalog_config, location_id)
                collection.add_link(link)
        if collection_config["Process"].get("JsonForm"):
            if location_id and catalog_config.get("geodb_empty_form"):
                # specific handling of geodb locations to replace with an empty jsonform
                collection.extra_fields["eodash:jsonform"] = get_full_url(catalog_config["geodb_empty_form"], catalog_config)
            else:
                # standard json form pass through
                collection.extra_fields["eodash:jsonform"] = get_full_url(collection_config["Process"]["JsonForm"], catalog_config)
        if collection_config["Process"].get("VegaDefinition"):
            collection.extra_fields["eodash:vegadefinition"] = get_full_url(collection_config["Process"]["VegaDefinition"], catalog_config)


def add_base_overlay_info(collection: Collection, catalog_config: dict, collection_config: dict) -> None:
    # add custom baselayers specially for this indicator
    # alternatively use default base layers defined
    if "BaseLayers" in collection_config or catalog_config.get("default_base_layers"):
        layers = collection_config.get("BaseLayers")
        if not layers:
            layers = read_config_file(catalog_config["default_base_layers"])
            if isinstance(layers, dict):
                layers = layers.get("layers")

        for layer in layers:
            if layer.get("protocol") in [
                "COG source",
                "GeoJSON source",
                "FlatGeobuf source",
                "GeoZarr source",
            ]:
                time_entry_structure, layer_config = convert_layers_config_to_assets_configs(layer)
                assets, style_link = add_raw_assets(time_entry_structure, layer_config, catalog_config, role="baselayer")
                for asset_key, asset in assets.items():
                    collection.add_asset(asset_key, asset)
                collection.add_link(style_link)
                collection.extra_fields["eodash:merge_assets"] = False
            else:
                link = create_web_map_link(collection, catalog_config, layer, role="baselayer")
                collection.add_link(link)
    # add custom overlays just for this indicator
    # alternatively use default overlays defined
    if "OverlayLayers" in collection_config or catalog_config.get("default_overlay_layers"):
        layers = collection_config.get("OverlayLayers")
        if not layers:
            layers = read_config_file(catalog_config["default_overlay_layers"])
            if isinstance(layers, dict):
                layers = layers.get("layers")

        for layer in layers:
            if layer.get("protocol") in [
                "COG source",
                "GeoJSON source",
                "FlatGeobuf source",
                "GeoZarr source",
            ]:
                time_entry_structure, layer_config = convert_layers_config_to_assets_configs(layer)
                assets, style_link = add_raw_assets(time_entry_structure, layer_config, catalog_config, role="overlay")
                for asset_key, asset in assets.items():
                    collection.add_asset(asset_key, asset)
                collection.extra_fields["eodash:merge_assets"] = False
                collection.add_link(style_link)
            else:
                link = create_web_map_link(collection, catalog_config, layer, role="overlay")
                collection.add_link(link)


def add_extra_fields(stac_object: Collection | Link, collection_config: dict, is_root_collection: bool = False) -> None:
    if isinstance(stac_object, Collection) and (updated := normalize_last_updated(collection_config.get("LastUpdated"))):
        stac_object.extra_fields["updated"] = updated
    if collection_config.get("Themes"):
        stac_object.extra_fields["themes"] = collection_config["Themes"]
    if (collection_config.get("Locations") or collection_config.get("Subcollections")) and is_root_collection:
        stac_object.extra_fields["locations"] = True
    if collection_config.get("Tags"):
        stac_object.extra_fields["tags"] = collection_config["Tags"]
    if collection_config.get("Satellite"):
        stac_object.extra_fields["satellite"] = collection_config["Satellite"]
    if collection_config.get("Sensor"):
        stac_object.extra_fields["sensor"] = collection_config["Sensor"]
    if collection_config.get("Agency"):
        stac_object.extra_fields["agency"] = collection_config["Agency"]
    if collection_config.get("EodashIdentifier"):
        stac_object.extra_fields["subcode"] = collection_config["EodashIdentifier"]
    if collection_config.get("CollectionGroup"):
        stac_object.extra_fields["collection_group"] = collection_config["CollectionGroup"]
    if collection_config.get("DataSource"):
        if collection_config["DataSource"].get("Spaceborne"):
            if collection_config["DataSource"]["Spaceborne"].get("Sensor"):
                stac_object.extra_fields["sensor"] = collection_config["DataSource"]["Spaceborne"]["Sensor"]
            if collection_config["DataSource"]["Spaceborne"].get("Satellite"):
                stac_object.extra_fields["satellite"] = collection_config["DataSource"]["Spaceborne"]["Satellite"]
        if collection_config["DataSource"].get("InSitu"):
            stac_object.extra_fields["insituSources"] = collection_config["DataSource"]["InSitu"]
        if collection_config["DataSource"].get("Other"):
            stac_object.extra_fields["otherSources"] = collection_config["DataSource"]["Other"]
    if collection_config.get("MapProjection"):
        stac_object.extra_fields["eodash:mapProjection"] = collection_config["MapProjection"]


def get_collection_datetimes_from_config(endpoint_config: dict) -> list[datetime]:
    times_datetimes: list[datetime] = []
    if endpoint_config:
        interval_between_dates = endpoint_config.get("WMSIntervalsBetweenDates")
        if endpoint_config.get("Times"):
            times = list(endpoint_config.get("Times", []))
            times_datetimes = sorted([parse_datestring_to_tz_aware_datetime(time) for time in times])
            if interval_between_dates:
                # convert to list of datetime_start and datetime_end
                times_datetimes = make_intervals(times_datetimes)
        elif endpoint_config.get("DateTimeInterval"):
            start = endpoint_config["DateTimeInterval"].get("Start", "2020-09-01T00:00:00Z")
            end = endpoint_config["DateTimeInterval"].get("End", "2020-10-01T00:00:00Z")
            timedelta_config = endpoint_config["DateTimeInterval"].get("Timedelta", {"days": 1})
            times_datetimes = generateDatetimesFromInterval(start, end, timedelta_config, interval_between_dates)
    return times_datetimes


def add_projection_info(endpoint_config: dict, stac_object: Item | Asset | Collection | Link) -> None:
    if proj := endpoint_config.get("DataProjection"):
        if isinstance(proj, str):
            if proj.lower().startswith("epsg"):
                # consider input such as "EPSG:4326"
                proj = proj.lower().split("epsg:")[1]
            # consider a number only
            proj = int(proj)
        if isinstance(proj, int):
            # only set if not existing on source stac_object
            if not stac_object.extra_fields.get("proj:epsg"):
                # handling EPSG code for "proj:epsg"
                stac_object.extra_fields["proj:epsg"] = proj
        elif isinstance(proj, dict):
            # custom handling due to incompatibility of proj4js supported syntax (WKT1)
            # and STAC supported syntax (projjson or WKT2)
            # so we are taking over the DataProjection as is and deal with it in the eodash client
            # in a non-standard compliant way
            # https://github.com/proj4js/proj4js/issues/400
            stac_object.extra_fields["eodash:proj4_def"] = proj
        else:
            raise Exception(f"Incorrect type of proj definition {proj}")


def add_authentication(stac_object: Item | Collection | Catalog, url: str, extra_fields_link: dict):
    if "mapbox" in url:
        # add authentication info
        auth_extension = "https://stac-extensions.github.io/authentication/v1.1.0/schema.json"
        if auth_extension not in stac_object.stac_extensions:
            stac_object.stac_extensions.append(auth_extension)
        stac_object.extra_fields["auth:schemes"] = {
            "mapboxauth": {
                "type": "apiKey",
                "name": "access_token",
                "in": "query",
            }
        }
        extra_fields_link["auth:refs"] = ["mapboxauth"]
    pass


def fetch_fallback_collection(
    catalog_config: dict,
    collection_config: dict,
    coll_path_rel_to_root_catalog: str,
    options: Options,
) -> Collection | None:
    endpoint_base = catalog_config.get("endpoint")
    if not endpoint_base:
        LOGGER.warning("No 'endpoint' in catalog_config; cannot fetch fallback collection.")
        return None

    endpoint_base = endpoint_base.rstrip("/") + "/"

    candidates = []
    coll_name = collection_config.get("Name", "").strip("/")
    rel_root = coll_path_rel_to_root_catalog.strip("/") if coll_path_rel_to_root_catalog else ""

    if rel_root and coll_name:
        nested_path = f"{rel_root}/{coll_name}"
        if nested_path not in candidates:
            candidates.append(nested_path)
    if rel_root and rel_root not in candidates:
        candidates.append(rel_root)
    if coll_name and coll_name not in candidates:
        candidates.append(coll_name)

    for candidate_path in candidates:
        candidate_url = urljoin(endpoint_base, f"{candidate_path}/collection.json")
        LOGGER.info(f"Attempting fallback fetch from: {candidate_url}")
        collection = load_fallback_collection_recursively(
            collection_url=candidate_url,
            catalog_config=catalog_config,
            options=options,
            rel_path=candidate_path,
        )
        if collection is not None:
            return collection

    LOGGER.warning(f"Fallback fetch failed for {collection_config.get('Name')} at candidates: {candidates}")
    return None


def build_input_data_wms_link(
    input_config: dict,
    endpoint_config: dict,
    time_object: datetime,
    raw_time_str: str | None = None,
) -> Link:
    url = input_config["Url"]
    hostname = urlparse(url).hostname or ""
    time_dimension = raw_time_str or format_datetime_to_isostring_zulu(time_object)
    if hostname in {"sentinel-hub.com", "sh.dataspace.copernicus.eu"} or hostname.endswith(".sentinel-hub.com"):
        time_delta = input_config.get("TimeDelta")
        duration = timedelta(minutes=time_delta) if time_delta is not None else timedelta(days=1)
        start = format_datetime_to_isostring_zulu(time_object)
        end = format_datetime_to_isostring_zulu(time_object + duration - timedelta(milliseconds=1))
        time_dimension = f"{start}/{end}"

        url = build_sh_wms_url(
            url,
            custom_env_id=input_config.get("CustomSHEnvId"),
            instance_id=input_config.get("InstanceId") or endpoint_config.get("InstanceId"),
        )

    return Link(
        rel="wms",
        target=url,
        media_type=endpoint_config.get("MimeType", "image/png"),
        title=input_config["Identifier"],
        extra_fields={
            "wms:layers": [input_config["Layers"]],
            "role": ["data"],
            "wms:dimensions": {"TIME": time_dimension},
        },
    )


def build_wms_xyz_item(
    match_input: dict,
    time_object: datetime,
    raw_time_str: str,
    aoi_id: str,
    bbox: list[float],
    geometry: dict,
    endpoint_config: dict,
    collection_config: dict,
) -> Item:
    item = Item(
        id=raw_time_str,
        bbox=bbox,
        properties={},
        geometry=geometry,
        datetime=time_object,
        assets={"dummy_asset": Asset(href="")},
    )
    match match_input["Type"]:
        case "WMS":
            item.add_link(build_input_data_wms_link(match_input, endpoint_config, time_object, raw_time_str))
        case "XYZ":
            url = match_input["Url"]
            extra_fields = {}
            date_formatted = time_object.strftime(match_input.get("DateFormat", "%Y_%m_%d"))
            target_url = url.replace("{time}", date_formatted)
            if site_mapping := match_input.get("SiteMapping"):
                site = site_mapping.get(aoi_id)
                if site:
                    target_url = target_url.replace("{site}", site)
            link = Link(
                rel="xyz",
                target=target_url,
                media_type="image/png",
                title=collection_config["Title"],
                extra_fields=extra_fields,
            )
            item.add_link(link)
    add_projection_info(endpoint_config, item)
    return item


def load_fallback_collection_recursively(
    collection_url: str,
    catalog_config: dict,
    options: Options,
    rel_path: str,
) -> Collection | None:
    try:
        resp = requests.get(collection_url, timeout=30)
        if resp.status_code != 200:
            LOGGER.warning(f"Failed to fetch fallback from {collection_url}, status: {resp.status_code}")
            return None
        coll_dict = resp.json()
        collection = Collection.from_dict(coll_dict)
    except Exception as e:
        LOGGER.warning(f"Error fetching/parsing fallback collection from {collection_url}: {e}")
        return None

    # Separate structural links from non-structural links before doing any PySTAC operations
    item_links = [lnk for lnk in collection.links if lnk.rel in [RelType.ITEM, "item"]]
    child_links = [lnk for lnk in collection.links if lnk.rel in [RelType.CHILD, "child"]]
    collection.links = [
        lnk
        for lnk in collection.links
        if lnk.rel
        not in [
            RelType.ROOT,
            "root",
            RelType.PARENT,
            "parent",
            RelType.SELF,
            "self",
            RelType.CHILD,
            "child",
            RelType.ITEM,
            "item",
        ]
    ]

    # Mirror the published storage format, even if this build uses a different one.
    direct_count = 0
    if parquet_asset := collection.assets.get("geoparquet"):
        if parquet_asset.href:
            parquet_url = urljoin(collection_url, parquet_asset.href)
            # Keep the remote mirror usable if downloading it fails. A published
            # total is safe to reuse as a direct count only on a leaf.
            parquet_asset.href = parquet_url
            if not child_links:
                direct_count = collection.extra_fields.get("stats:items", {}).get("count", 0)
            local_dest_dir = f"{options.outputpath}/{catalog_config['id']}/{rel_path}"
            os.makedirs(local_dest_dir, exist_ok=True)
            local_parquet_file = f"{local_dest_dir}/items.parquet"
            try:
                LOGGER.info(f"Downloading fallback GeoParquet from {parquet_url} to {local_parquet_file}")
                p_resp = requests.get(parquet_url, timeout=60)
                if p_resp.status_code == 200:
                    source = pq.ParquetFile(io.BytesIO(p_resp.content))
                    with pq.ParquetWriter(local_parquet_file, source.schema_arrow, write_page_index=True) as writer:
                        for row_group in range(source.num_row_groups):
                            writer.write_table(source.read_row_group(row_group))
                    local_parquet_asset = Asset(
                        href="./items.parquet",
                        media_type="application/vnd.apache.parquet",
                        title=parquet_asset.title or "GeoParquet Items",
                        roles=parquet_asset.roles or ["collection-mirror"],
                    )
                    collection.add_asset("geoparquet", local_parquet_asset)
                    FileExtension.ext(local_parquet_asset, add_if_missing=True).size = os.path.getsize(local_parquet_file)
                    direct_count = source.metadata.num_rows
                else:
                    LOGGER.warning(f"Failed download GeoParquet {parquet_url}: {p_resp.status_code}")
            except Exception as e:
                LOGGER.warning(f"Exception downloading GeoParquet asset from {parquet_url}: {e}")
    else:
        # Load items if any
        for item_link in item_links:
            item_url = urljoin(collection_url, item_link.target)
            try:
                item_resp = requests.get(item_url, timeout=30)
                if item_resp.status_code == 200:
                    item_dict = item_resp.json()
                    item = Item.from_dict(item_dict)
                    item.links = [
                        lnk
                        for lnk in item.links
                        if lnk.rel
                        not in [
                            RelType.ROOT,
                            "root",
                            RelType.PARENT,
                            "parent",
                            RelType.COLLECTION,
                            "collection",
                            RelType.SELF,
                            "self",
                        ]
                    ]
                    new_item_link = collection.add_item(item)
                    # Legacy deployments may contain the synthetic epoch item
                    # added for STAC Browser. The interval distinguishes it from
                    # real time entries that also use a dummy asset.
                    is_placeholder = (
                        set(item.assets) == {"dummy_asset"}
                        and item.datetime == datetime(1970, 1, 1, tzinfo=timezone.utc)
                        and item.properties.get("start_datetime") == "1970-01-01T00:00:00Z"
                        and "end_datetime" in item.properties
                    )
                    if not is_placeholder:
                        direct_count += 1
                    if item_link.extra_fields and new_item_link:
                        new_item_link.extra_fields.update(item_link.extra_fields)
                else:
                    LOGGER.warning(f"Failed to fetch item from {item_url}: status {item_resp.status_code}")
            except Exception as e:
                LOGGER.warning(f"Error loading item from {item_url}: {e}")

    set_direct_item_count(collection, direct_count)

    # Recursively load child collections if any
    for child_link in child_links:
        child_url = urljoin(collection_url, child_link.target)
        child_id = child_link.extra_fields.get("id") or os.path.basename(os.path.dirname(child_url))
        child_rel_path = f"{rel_path}/{child_id}" if rel_path else child_id
        child_coll = load_fallback_collection_recursively(
            collection_url=child_url,
            catalog_config=catalog_config,
            options=options,
            rel_path=child_rel_path,
        )
        if child_coll:
            new_link = collection.add_child(child_coll)
            if child_link.extra_fields and new_link:
                new_link.extra_fields.update(child_link.extra_fields)

    return collection
