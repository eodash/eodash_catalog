import pytest

from eodash_catalog.stac_handling import generate_rasterform
from eodash_catalog.utils import generate_veda_cog_link


def test_veda_small_span_preserves_defaults():
    form = generate_rasterform({"Name": "VEDA", "Rescale": [0.000408, 0.000419]})
    fields = form["jsonform"]["properties"]
    low, high = (fields["vminmax"]["properties"][key] for key in ("vmin", "vmax"))
    assert (low["minimum"], high["maximum"], low["step"]) == (0.0004052, 0.0004218, 1e-7)
    assert (low["default"], high["default"]) == (0.000408, 0.000419)
    assert fields["rescale"]["template"] == "{{vminmax.vmin}},{{vminmax.vmax}}"


def test_veda_scientific_string_and_display_multiplier():
    config = {"Name": "VEDA", "EndPoint": "https://example.com/api/stac/", "Rescale": [0, "37e14"], "DisplayUnitMultiplier": 1e-14}
    form = generate_rasterform(config)
    slider = form["jsonform"]["properties"]["vminmax"]
    assert slider["properties"]["vmin"]["minimum"] == 0
    assert slider["properties"]["vmax"]["default"] == 3.7e15
    assert slider["properties"]["vmax"]["step"] > 1e12
    assert slider["options"]["displayUnitMultiplier"] == form["legend"]["displayUnitMultiplier"] == 1e-14
    assert "&rescale=0,37e14" in generate_veda_cog_link(config, None)


@pytest.mark.parametrize("rescale", [[-9, -5], [-2, 3], [1e-12, 1.01e-12]])
def test_xcube_infers_a_grid_from_the_span(rescale):
    fields = generate_rasterform({"Name": "xcube", "Rescale": rescale})["jsonform"]["properties"]
    lo, hi = (fields["vminmax"]["properties"][key] for key in ("vmin", "vmax"))
    assert [lo["default"], hi["default"]] == rescale
    assert lo["minimum"] < rescale[0] < rescale[1] < hi["maximum"]
    assert 80 <= (hi["maximum"] - lo["minimum"]) / lo["step"] <= 250


def test_marine_style_range_has_positive_log_bounds():
    form = generate_rasterform(
        {
            "Name": "marinedatastore",
            "Dimensions": {"style": "cmap:thermal,range:0.01/10,logScale"},
            "ScientificRange": [1, 2],
        }
    )
    fields = form["jsonform"]["properties"]
    low, high = (fields["vminmax"]["properties"][key] for key in ("vmin", "vmax"))
    assert 0 < low["minimum"] <= low["default"] == 0.01
    assert high["maximum"] > high["default"] == 10
    assert form["legend"]["scaleType"] == "log10"
    assert fields["style"]["template"] == "cmap:{{cmap}},range:{{vminmax.vmin}}/{{vminmax.vmax}}{{logScale}}"


@pytest.mark.parametrize("rescale", [[4, 4], [4, 0], [0, "NaN"], [[0, 1], [1, 2]]])
def test_veda_preserves_other_controls_when_range_is_unsupported(rescale):
    config = {"Name": "VEDA", "EndPoint": "https://example.com/api/stac/", "Rescale": rescale, "ColormapName": "reds"}
    fields = generate_rasterform(config)["jsonform"]["properties"]
    assert list(fields) == ["colormap_name"]
    if isinstance(rescale[0], list):
        assert "&rescale=0,1&rescale=1,2" in generate_veda_cog_link(config, None)
