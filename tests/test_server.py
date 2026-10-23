"""Tests for erddap-mcp. All HTTP is mocked — no network needed."""

import asyncio
import json

import pytest

import server


def run(coro):
    return asyncio.run(coro)


def make_tool(name, arguments):
    return run(server.call_tool(name, arguments))[0].text


# ----- fake transport -----------------------------------------------------------


def patch_http(monkeypatch, responder):
    """Replace server._http_get with a function(text) -> str responder."""

    async def fake_get(url: str) -> str:
        return responder(url)

    monkeypatch.setattr(server, "_http_get", fake_get)


def erddap_json(cols, types_, rows, units=None):
    return json.dumps({
        "table": {"columnNames": cols, "columnTypes": types_,
                  "columnUnits": units or [None] * len(cols), "rows": rows}
    })


SEARCH_BODY = erddap_json(
    ["griddap", "Subset", "tabledap", "Title", "Institution", "Dataset ID"],
    ["String", "String", "String", "String", "String", "String"],
    [
        ["https://x/erddap/griddap/jplMURSST41.html", "", "", "MUR SST Analysis", "NASA/JPL", "jplMURSST41"],
        ["", "", "https://x/erddap/tabledap/ndbc.html", "NDBC Buoys", "NOAA", "ndbc"],
    ],
)

INFO_BODY = erddap_json(
    ["Row Type", "Variable Name", "Attribute Name", "Data Type", "Value"],
    ["String", "String", "String", "String", "String"],
    [
        ["attribute", "NC_GLOBAL", "title", "String", "MUR SST Analysis"],
        ["attribute", "NC_GLOBAL", "institution", "String", "NASA/JPL"],
        ["attribute", "NC_GLOBAL", "cdm_data_type", "String", "Grid"],
        ["attribute", "NC_GLOBAL", "time_coverage_start", "String", "2002-06-01T09:00:00Z"],
        ["attribute", "NC_GLOBAL", "geospatial_lat_min", "float", "30.0"],
        ["variable", "analysed_sst", "", "double", ""],
        ["variable", "time", "", "double", ""],
        ["variable", "latitude", "", "float", ""],
        ["variable", "longitude", "", "float", ""],
    ],
)

DATA_BODY = erddap_json(
    ["time", "latitude", "longitude", "analysed_sst"],
    ["String", "float", "float", "double"],
    [["2026-10-22T09:00:00Z", 36.5, -122.5, 18.605], ["2026-10-22T09:00:00Z", 36.5, -122.49, 18.615]],
    ["UTC", "degrees_north", "degrees_east", "degree_C"],
)


# ----- resolve_server ------------------------------------------------------------


def test_resolve_server_nicknames():
    assert server.resolve_server("coastwatch") == "https://coastwatch.pfeg.noaa.gov/erddap"
    assert server.resolve_server("COASTWATCH") == "https://coastwatch.pfeg.noaa.gov/erddap"


def test_resolve_server_urls_get_erddap_suffix():
    assert server.resolve_server("https://example.com/erddap") == "https://example.com/erddap"
    assert server.resolve_server("https://example.com/erddap/") == "https://example.com/erddap"
    assert server.resolve_server("https://example.com/erddap") == server.resolve_server("https://example.com/erddap/")
    assert server.resolve_server("http://example.com") == "http://example.com/erddap"


def test_resolve_server_rejects_garbage():
    with pytest.raises(ValueError):
        server.resolve_server("not a server")
    with pytest.raises(ValueError):
        server.resolve_server("")


def test_dataset_id_validation():
    with pytest.raises(ValueError):
        server._check_dataset_id("../etc/passwd")
    with pytest.raises(ValueError):
        server._check_dataset_id("bad id with spaces")
    assert server._check_dataset_id(" jplMURSST41 ") == "jplMURSST41"


# ----- query builders ------------------------------------------------------------


def test_build_tabledap_query_orders_parts():
    parts = server.build_tabledap_query(
        ["station", "WTMP"], "2026-10-22T00:00:00Z", "2026-10-23T00:00:00Z",
        None, None, None, None, {"WTMP": "!=NaN"}, True,
    )
    assert parts[0] == ("station,WTMP", "")
    assert ("time>=2026-10-22T00:00:00Z", "") in parts
    assert ("time<=2026-10-23T00:00:00Z", "") in parts
    assert ("WTMP!=NaN", "") in parts
    assert ("distinct()", "") in parts


def test_build_tabledap_requires_variables():
    with pytest.raises(ValueError):
        server.build_tabledap_query([], None, None, None, None, None, None, None, False)
    with pytest.raises(ValueError):
        server.build_tabledap_query(["a", ""], None, None, None, None, None, None, None, False)


def test_build_tabledap_lat_lon_bounds():
    parts = server.build_tabledap_query(["sst"], None, None, 10.0, 20.0, -30.0, -20.0, None, False)
    assert ("latitude>=10.0", "") in parts
    assert ("longitude>=-30.0", "") in parts


def test_build_tabledap_validates_box_ordering():
    out = make_tool("query_tabledap", {"server": "coastwatch", "dataset_id": "x",
                                       "variables": ["sst"], "lat_min": 20, "lat_max": 10})
    assert out.startswith("Error:")


def test_parse_constraint_quoting():
    assert server._parse_constraint("WTMP", "!=NaN") == ("WTMP!=NaN", "")
    assert server._parse_constraint("station", "=NDBC46022") == ('station="NDBC46022"', "")
    assert server._parse_constraint("depth", ">=10") == ("depth>=10", "")
    assert server._parse_constraint("code", '=~"460.*"') == ('code=~"460.*"', "")


def test_parse_constraint_rejects_missing_operator():
    with pytest.raises(ValueError):
        server._parse_constraint("WTMP", "NaN")
    with pytest.raises(ValueError):
        server._parse_constraint("bad-var!", "=5")


def test_build_griddap_slices_shapes():
    s = server.build_griddap_slices("last", 36.5, 37.0, -122.5, -122.0, None, 1)
    assert s == "[(last)][(36.5):1:(37)][(-122.5):1:(-122)]"
    s2 = server.build_griddap_slices("2026-10-22T09:00:00Z", 36.5, 36.5, -122.5, -122.5, 0.0, 2)
    assert s2 == "[(2026-10-22T09:00:00Z)][(0)][(36.5):2:(36.5)][(-122.5):2:(-122.5)]"


def test_build_griddap_rejects_huge_boxes():
    with pytest.raises(ValueError):
        server.build_griddap_slices("last", -90, 90, -180, 180, None, 1)


def test_build_griddap_validates_time():
    with pytest.raises(ValueError):
        server.build_griddap_slices("DROP TABLE", None, None, None, None, None, 1)


# ----- parsing / formatting ------------------------------------------------------


def test_parse_info_extracts_meta_and_vars():
    info = server.parse_info(INFO_BODY)
    assert info["meta"]["title"] == "MUR SST Analysis"
    assert "analysed_sst" in info["variables"] and "latitude" in info["variables"]


def test_format_table_caps_and_renders():
    parsed = server.parse_table(DATA_BODY)
    out = server.format_table(parsed, "test", 1)
    assert "(2 rows)" in out and "… and 1 more" in out
    assert "18.605" in out and "degree_C" in out


def test_format_table_empty_hint():
    parsed = server.parse_table(erddap_json(["a"], ["int"], []))
    out = server.format_table(parsed, "test", 10)
    assert "No rows matched" in out


def test_format_search_picks_columns():
    parsed = server.parse_table(SEARCH_BODY)
    out = server.format_search(parsed, "sst", 15)
    assert "jplMURSST41 [Grid]" in out and "ndbc [Table]" in out


# ----- tool: search_datasets -----------------------------------------------------


def test_search_datasets_happy_path(monkeypatch):
    seen = {}

    def responder(url):
        seen["url"] = url
        return SEARCH_BODY

    patch_http(monkeypatch, responder)
    out = make_tool("search_datasets", {"server": "coastwatch", "query": "sst"})
    assert "jplMURSST41" in out
    assert "searchFor=sst" in seen["url"]


def test_search_datasets_requires_query(monkeypatch):
    patch_http(monkeypatch, lambda url: SEARCH_BODY)
    out = make_tool("search_datasets", {"server": "coastwatch", "query": "  "})
    assert out.startswith("Error:")


# ----- tool: dataset_info --------------------------------------------------------


def test_dataset_info_happy_path(monkeypatch):
    patch_http(monkeypatch, lambda url: INFO_BODY if "/info/" in url else "")
    out = make_tool("dataset_info", {"server": "coastwatch", "dataset_id": "jplMURSST41"})
    assert "MUR SST Analysis" in out
    assert "NASA/JPL" in out
    assert "analysed_sst" in out


# ----- tool: query_tabledap ------------------------------------------------------


def test_query_tabledap_happy_path(monkeypatch):
    seen = {}

    def responder(url):
        seen["url"] = url
        return DATA_BODY

    patch_http(monkeypatch, responder)
    out = make_tool("query_tabledap", {
        "server": "coastwatch", "dataset_id": "cwwcNDBCMet",
        "variables": ["station", "WTMP"],
        "time_min": "2026-10-22T00:00:00Z", "time_max": "2026-10-22T06:00:00Z",
        "constraints": {"WTMP": "!=NaN"},
    })
    assert "analysed_sst" in out and "18.605" in out
    url = seen["url"]
    assert "/tabledap/cwwcNDBCMet.json" in url
    assert "time%3E%3D2026-10-22T00%3A00%3A00Z" in url
    assert "WTMP%21%3DNaN" in url


def test_query_tabledap_surfaces_erddap_error(monkeypatch):
    def responder(url):
        return 'Error {\n    code=400;\n    message="Bad Request: Query error: Unrecognized variable=\\"wtmp\\".";\n}\n'

    patch_http(monkeypatch, responder)
    out = make_tool("query_tabledap", {"server": "coastwatch", "dataset_id": "x",
                                       "variables": ["wtmp"]})
    assert "Unrecognized variable" in out


def test_query_tabledap_requires_variable_list(monkeypatch):
    patch_http(monkeypatch, lambda url: DATA_BODY)
    out = make_tool("query_tabledap", {"server": "coastwatch", "dataset_id": "x",
                                       "variables": "station"})
    assert out.startswith("Error:")


def test_query_tabledap_bad_iso_time(monkeypatch):
    patch_http(monkeypatch, lambda url: DATA_BODY)
    out = make_tool("query_tabledap", {"server": "coastwatch", "dataset_id": "x",
                                       "variables": ["time"], "time_min": "yesterday"})
    assert out.startswith("Error:")


# ----- tool: query_griddap -------------------------------------------------------


def test_query_griddap_happy_path(monkeypatch):
    seen = {}

    def responder(url):
        seen["url"] = url
        return DATA_BODY

    patch_http(monkeypatch, responder)
    out = make_tool("query_griddap", {
        "server": "coastwatch", "dataset_id": "jplMURSST41", "variable": "analysed_sst",
        "lat_min": 36.5, "lat_max": 37.0, "lon_min": -122.5, "lon_max": -122.0,
    })
    assert "analysed_sst" in out
    assert "/griddap/jplMURSST41.json" in seen["url"]
    assert "%28last%29" in seen["url"]


def test_query_griddap_rejects_bad_variable(monkeypatch):
    patch_http(monkeypatch, lambda url: DATA_BODY)
    out = make_tool("query_griddap", {"server": "coastwatch", "dataset_id": "x", "variable": "a; b"})
    assert out.startswith("Error:")


# ----- tool: list_servers --------------------------------------------------------


def test_list_servers(monkeypatch):
    patch_http(monkeypatch, lambda url: "")
    out = make_tool("list_servers", {})
    assert "coastwatch" in out and "emodnet" in out


def test_unknown_tool():
    out = make_tool("nope", {})
    assert "Unknown tool" in out


def test_tools_are_listed():
    tools = run(server.list_tools())
    assert {t.name for t in tools} == {
        "list_servers", "search_datasets", "dataset_info", "query_tabledap", "query_griddap",
    }
