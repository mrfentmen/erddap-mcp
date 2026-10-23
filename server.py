"""erddap-mcp — MCP server over the ERDDAP ocean-data protocol.

ERDDAP (Environmental Research Division's Data Access Program) is the
standard data-server protocol for oceanographic and environmental data:
satellite SST, Argo profiling floats, IOOS gliders, NDBC buoys, EMODnet
physics sensors, NCEI archives and hundreds more — all keyless, all
speakable with the same three endpoints (search, info, tabledap/griddap).

This server lets an LLM client ask: "find datasets about sea surface
temperature", "what variables and time coverage does dataset X have?",
"give me the last week of water temperature from buoy NDBC46022",
"show me today's SST around the Farallon Islands" — against any ERDDAP
server. Keyless, read-only.

A handful of well-known public servers are built in; any other ERDDAP
base URL works too (it just has to end in /erddap).
"""

from __future__ import annotations

import json
import re
import time
import urllib.parse

import httpx
from mcp import types
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import TextContent
from starlette.applications import Starlette
from starlette.routing import Mount, Route
from mcp.server.sse import SseServerTransport
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager

USER_AGENT = "erddap-mcp/0.1 (MCP server; ERDDAP ocean data)"
TIMEOUT = 60.0
CACHE_TTL = 60.0  # seconds — search/index responses, not data queries
DEFAULT_MAX_ROWS = 50
ABS_MAX_ROWS = 500
DEFAULT_STRIDE = 1
MAX_STRIDE_CELLS = 20_000  # guard against accidentally pulling a full raster

# Curated public ERDDAP servers (all keyless).
SERVERS: dict[str, str] = {
    "coastwatch": "https://coastwatch.pfeg.noaa.gov/erddap",
    "emodnet": "https://erddap.emodnet-physics.eu/erddap",
    "ifremer": "https://erddap.ifremer.fr/erddap",
    "gliders": "https://gliders.ioos.us/erddap",
    "ncei": "https://www.ncei.noaa.gov/erddap",
}

_DATASET_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,80}$")
_ERROR_RE = re.compile(r"Error\s*\{\s*code=(\d+);\s*message=\"(.*?)\"\s*;?\s*\}", re.DOTALL)

_query_cache: dict[tuple, tuple[float, str]] = {}

app = Server("erddap-mcp")

_VALID_OPS = ("=~", "!=", "<=", ">=", "<", ">", "=")


# ----- server resolution ---------------------------------------------------------


def resolve_server(name: str) -> str:
    """Map a curated nickname or URL to a canonical ERDDAP base URL."""
    raw = (name or "").strip().rstrip("/")
    if not raw:
        raise ValueError("server is required (a nickname like 'coastwatch' or an https://.../erddap URL)")
    key = raw.lower()
    for nick, url in SERVERS.items():
        if key == nick.lower():
            return url
    if raw.startswith("http://") or raw.startswith("https://"):
        if not raw.endswith("/erddap"):
            return raw + "/erddap"
        return raw
    known = ", ".join(sorted(SERVERS))
    raise ValueError(f"unknown server '{name}' — use a nickname ({known}) or a full https://.../erddap URL")


def _check_dataset_id(dataset_id: str) -> str:
    ds = (dataset_id or "").strip()
    if not _DATASET_ID_RE.fullmatch(ds):
        raise ValueError("dataset_id must be 1-80 letters/digits/dash/underscore")
    return ds


# ----- fetching ------------------------------------------------------------------


async def _http_get(url: str) -> str:
    async with httpx.AsyncClient(timeout=TIMEOUT, headers={"User-Agent": USER_AGENT}, follow_redirects=True) as client:
        try:
            r = await client.get(url)
        except (httpx.TimeoutException, httpx.TransportError) as e:
            raise ValueError(f"ERDDAP server unreachable: {type(e).__name__}: {e}") from e
    if r.status_code != 200:
        # ERDDAP puts useful messages in Error {...} bodies even for 400/404/500.
        m = _ERROR_RE.search(r.text)
        if m:
            raise ValueError(f"ERDDAP error {m.group(1)}: {m.group(2).strip()}")
        raise ValueError(f"ERDDAP server returned HTTP {r.status_code}.")
    return r.text


async def erddap_get(base: str, path: str, params: list[tuple[str, str]] | None, cacheable: bool) -> str:
    """GET a JSON endpoint; caches only when cacheable (search/info, not data)."""
    query = ""
    if params:
        query = "&".join(
            urllib.parse.quote(k, safe="") + (f"={urllib.parse.quote(v, safe='')}" if v else "")
            for k, v in params
        )
    url = f"{base}/{path}?{query}" if query else f"{base}/{path}"
    key = ("url", url)
    if cacheable:
        cached = _query_cache.get(key)
        if cached and time.monotonic() - cached[0] < CACHE_TTL:
            return cached[1]
    text = await _http_get(url)
    # ERDDAP can also return Error {...} bodies with a 200 in odd cases.
    m = _ERROR_RE.search(text)
    if m:
        raise ValueError(f"ERDDAP error {m.group(1)}: {m.group(2).strip()}")
    if cacheable:
        _query_cache[key] = (time.monotonic(), text)
    return text


def parse_table(text: str) -> dict:
    """Parse an ERDDAP .json response into columnNames/columnTypes/rows."""
    try:
        data = json.loads(text)
    except json.JSONDecodeError as e:
        raise ValueError(f"ERDDAP returned non-JSON data: {e}") from e
    table = data.get("table")
    if not isinstance(table, dict):
        raise ValueError("unexpected ERDDAP response shape (no 'table' object)")
    cols = table.get("columnNames", [])
    types = table.get("columnTypes", [])
    units = table.get("columnUnits", [])
    rows = table.get("rows", [])
    return {"columns": cols, "types": types, "units": units, "rows": rows}


# ----- query builders ------------------------------------------------------------


def build_tabledap_query(
    variables: list[str],
    time_min: str | None,
    time_max: str | None,
    lat_min: float | None,
    lat_max: float | None,
    lon_min: float | None,
    lon_max: float | None,
    extra_constraints: dict[str, str] | None,
    distinct: bool,
) -> list[tuple[str, str]]:
    """Build the ordered (key, value) list for a tabledap query."""
    if not variables or any(not isinstance(v, str) or not v.strip() for v in variables):
        raise ValueError("variables must be a non-empty list of dataset variable names")
    parts: list[tuple[str, str]] = [(",".join(v.strip() for v in variables), "")]
    if time_min:
        parts.append(_constraint("time", ">=", time_min))
    if time_max:
        parts.append(_constraint("time", "<=", time_max))
    if lat_min is not None:
        parts.append(_constraint("latitude", ">=", _num(lat_min, "lat_min")))
    if lat_max is not None:
        parts.append(_constraint("latitude", "<=", _num(lat_max, "lat_max")))
    if lon_min is not None:
        parts.append(_constraint("longitude", ">=", _num(lon_min, "lon_min")))
    if lon_max is not None:
        parts.append(_constraint("longitude", "<=", _num(lon_max, "lon_max")))
    for var, expr in (extra_constraints or {}).items():
        parts.append(_parse_constraint(var, expr))
    if distinct:
        parts.append(("distinct()", ""))
    return parts


def _constraint(var: str, op: str, value: str | float) -> tuple[str, str]:
    return (f"{var}{op}{value}", "")


def _num(value, label: str) -> float:
    try:
        v = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{label} must be a number") from None
    return v


def _parse_constraint(var: str, expr: str) -> tuple[str, str]:
    """Validate one extra constraint as variable + operator + value."""
    var = (var or "").strip()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", var):
        raise ValueError(f"constraint variable '{var}' is not a valid variable name")
    if not isinstance(expr, str):
        raise ValueError(f"constraint value for '{var}' must be a string like '=5.0', '!=NaN', '>=10' or '~abc'")
    for op in _VALID_OPS:
        if expr.startswith(op):
            value = expr[len(op):]
            break
    else:
        raise ValueError(
            f"constraint value for '{var}' must start with an operator ({', '.join(_VALID_OPS)}), got {expr!r}"
        )
    value = value.strip()
    if not value:
        raise ValueError(f"constraint value for '{var}' is empty")
    if op == "=~":
        if not value.startswith('"') or not value.endswith('"'):
            value = f'"{value}"'
        return (f"{var}{op}{value}", "")
    if value.startswith('"') and value.endswith('"'):
        pass  # quoted string — keep
    else:
        try:
            float(value)
        except ValueError:
            value = f'"{value}"'
    return (f"{var}{op}{value}", "")


def build_griddap_slices(
    time: str | None,
    lat_min: float | None, lat_max: float | None,
    lon_min: float | None, lon_max: float | None,
    depth: float | None,
    stride: int,
) -> str:
    """Build the bracket-slice syntax for a griddap query.

    Order follows ERDDAP axis order: time, depth (optional), latitude, longitude.
    """
    stride = _clamp_int(stride, 1, 100, DEFAULT_STRIDE)
    n_points = 1
    lat_step = lon_step = stride
    if lat_min is not None and lat_max is not None:
        n_points *= max(1, int(abs(_num(lat_max, "lat_max") - _num(lat_min, "lat_min"))) // stride + 1)
    if lon_min is not None and lon_max is not None:
        n_points *= max(1, int(abs(_num(lon_max, "lon_max") - _num(lon_min, "lon_min"))) // stride + 1)
    if n_points > MAX_STRIDE_CELLS:
        raise ValueError(
            f"query would request ~{n_points} cells — narrow the lat/lon range or raise stride (max {MAX_STRIDE_CELLS})"
        )
    t = (time or "last").strip() or "last"
    if not re.fullmatch(r"(last|first|[0-9]{1,4}|[0-9TZ:+\-.]+)", t):
        raise ValueError("time must be 'last', 'first', a row index, or an ISO timestamp like 2026-10-22T00:00:00Z")
    slices = [f"[({t})]"]
    if depth is not None:
        slices.append(f"[({_num(depth, 'depth'):g})]")
    if lat_min is not None and lat_max is not None:
        slices.append(f"[({_num(lat_min, 'lat_min'):g}):{lat_step}:({_num(lat_max, 'lat_max'):g})]")
    elif lat_min is not None or lat_max is not None:
        raise ValueError("lat_min and lat_max must be given together")
    if lon_min is not None and lon_max is not None:
        slices.append(f"[({_num(lon_min, 'lon_min'):g}):{lon_step}:({_num(lon_max, 'lon_max'):g})]")
    elif lon_min is not None or lon_max is not None:
        raise ValueError("lon_min and lon_max must be given together")
    return "".join(slices)


def _clamp_int(value, lo: int, hi: int, default: int) -> int:
    try:
        return max(lo, min(int(value), hi))
    except (TypeError, ValueError):
        return default


# ----- info / coverage parsing ---------------------------------------------------


def parse_info(text: str) -> dict:
    """Parse /info/{ds}/index.json into metadata, variables and coverage."""
    parsed = parse_table(text)
    rows = parsed["rows"]
    meta: dict[str, str] = {}
    variables: list[str] = []
    for row in rows:
        row_type, var, attr, _dtype, value = (row + [""] * 5)[:5]
        if row_type == "attribute" and var == "NC_GLOBAL":
            meta[attr] = value
        elif row_type == "variable":
            variables.append(var)
    return {"meta": meta, "variables": variables}


def format_dataset_info(ds: str, info: dict) -> str:
    meta, variables = info["meta"], info["variables"]
    lines = [f"## Dataset {ds}", ""]
    title = meta.get("title", "(no title)")
    lines.append(f"**{title}**")
    if meta.get("institution"):
        lines.append(f"- Institution: {meta['institution']}")
    if meta.get("cdm_data_type"):
        lines.append(f"- Data type: {meta['cdm_data_type']}")
    if meta.get("summary"):
        summary = re.sub(r"\s+", " ", meta["summary"]).strip()
        if len(summary) > 500:
            summary = summary[:500] + "…"
        lines.append(f"- Summary: {summary}")
    coverage = []
    for key, label in (("time_coverage_start", "time start"), ("time_coverage_end", "time end"),
                       ("geospatial_lat_min", "lat min"), ("geospatial_lat_max", "lat max"),
                       ("geospatial_lon_min", "lon min"), ("geospatial_lon_max", "lon max"),
                       ("geospatial_vertical_min", "depth min"), ("geospatial_vertical_max", "depth max")):
        if meta.get(key):
            coverage.append(f"{label} {meta[key]}")
    if coverage:
        lines.append(f"- Coverage: {'; '.join(coverage)}")
    lines.append(f"- Variables: {', '.join(variables)}" if variables else "- Variables: (none listed)")
    lines.append("")
    lines.append(f"Query it with query_tabledap (or query_griddap if data type is Grid) on variables from the list above.")
    return "\n".join(lines)


# ----- formatting ----------------------------------------------------------------


def format_table(parsed: dict, title: str, max_rows: int) -> str:
    rows, cols = parsed["rows"], parsed["columns"]
    units = parsed["units"]
    shown = rows[:max_rows]
    lines = [f"## {title} ({len(rows)} rows)", ""]
    if not rows:
        lines.append("No rows matched the query — widen the time/space window or drop the NaN filter.")
        return "\n".join(lines)
    header = " | ".join(
        f"{c} ({u})" if u else str(c) for c, u in zip(cols, units + [None] * len(cols))
    )
    lines.append(header)
    lines.append("-" * len(header))
    for row in shown:
        lines.append(" | ".join(_cell(v) for v in row))
    if len(rows) > max_rows:
        lines.append(f"… and {len(rows) - max_rows} more (raise max_rows up to {ABS_MAX_ROWS} or narrow the query)")
    return "\n".join(lines)


def _cell(v) -> str:
    if v is None:
        return "-"
    if isinstance(v, float):
        return f"{v:g}"
    return str(v)


def format_search(parsed: dict, query: str, limit: int) -> str:
    """Search results share the table shape; pick the useful columns."""
    cols = parsed["columns"]
    rows = parsed["rows"]
    idx = {c: i for i, c in enumerate(cols)}
    lines = [f"## ERDDAP datasets matching '{query}' ({len(rows)} found)", ""]
    if not rows:
        lines.append("No datasets matched. Try broader keywords or another server (list_servers).")
        return "\n".join(lines)
    for row in rows[:limit]:
        title = row[idx["Title"]] if "Title" in idx else ""
        ds = row[idx["Dataset ID"]] if "Dataset ID" in idx else "?"
        inst = row[idx["Institution"]] if "Institution" in idx else ""
        dtype = ""
        if "griddap" in idx and row[idx["griddap"]]:
            dtype = "Grid"
        elif "tabledap" in idx and row[idx["tabledap"]]:
            dtype = "Table"
        lines.append(f"- {ds} [{dtype}]  {title}  ({inst})")
    if len(rows) > limit:
        lines.append(f"… and {len(rows) - limit} more")
    lines.append("")
    lines.append("Use dataset_info on a Dataset ID to see variables, coverage and how to query it.")
    return "\n".join(lines)


# ----- tool spec -----------------------------------------------------------------

LIST_TOOLS_SPEC = [
    ("list_servers", "List the curated public ERDDAP ocean-data servers this MCP knows (SST, Argo floats, gliders, buoys, EMODnet…).",
     {}),
    ("search_datasets", "Search a server's dataset catalogue by keyword; returns dataset IDs with title and institution.",
     {"server": {"type": "string", "description": "Server nickname from list_servers, or any https://.../erddap URL."},
      "query": {"type": "string", "description": "Search keywords, e.g. 'sea surface temperature' or 'argo float'."},
      "limit": {"type": "integer", "description": "Max datasets to show (default 15)."}}),
    ("dataset_info", "Metadata for one dataset: title, institution, summary, time/space coverage, and the full variable list you can query.",
     {"server": {"type": "string", "description": "Server nickname or URL."},
      "dataset_id": {"type": "string", "description": "Dataset ID from search_datasets."}}),
    ("query_tabledap", "Query a tabular dataset (sensors, buoys, floats, gliders): variables + time range + optional lat/lon box and extra constraints.",
     {"server": {"type": "string", "description": "Server nickname or URL."},
      "dataset_id": {"type": "string", "description": "Dataset ID."},
      "variables": {"type": "array", "items": {"type": "string"}, "description": "Variables to return, e.g. ['station','WTMP']. Must include 'time' for time-series data."},
      "time_min": {"type": "string", "description": "ISO start, e.g. 2026-10-20T00:00:00Z."},
      "time_max": {"type": "string", "description": "ISO end."},
      "lat_min": {"type": "number", "description": "Optional latitude lower bound."},
      "lat_max": {"type": "number", "description": "Optional latitude upper bound."},
      "lon_min": {"type": "number", "description": "Optional longitude lower bound."},
      "lon_max": {"type": "number", "description": "Optional longitude upper bound."},
      "constraints": {"type": "object", "description": "Optional extra filters as {variable: 'op value'} pairs, e.g. {'WTMP': '!=NaN'} — operators = != < > <= >= =~ ."},
      "distinct": {"type": "boolean", "description": "Deduplicate rows (default false)."},
      "max_rows": {"type": "integer", "description": "Max rows shown (default 50, hard cap 500)."}}),
    ("query_griddap", "Query a gridded dataset (satellite SST, analysis fields) at a point or lat/lon box; time defaults to the latest grid.",
     {"server": {"type": "string", "description": "Server nickname or URL."},
      "dataset_id": {"type": "string", "description": "Dataset ID (must be a Grid dataset)."},
      "variable": {"type": "string", "description": "One data variable, e.g. 'analysed_sst'."},
      "time": {"type": "string", "description": "'last' (default), 'first', a row index, or ISO timestamp."},
      "depth": {"type": "number", "description": "Optional depth/altitude value."},
      "lat_min": {"type": "number", "description": "Latitude lower bound."},
      "lat_max": {"type": "number", "description": "Latitude upper bound."},
      "lon_min": {"type": "number", "description": "Longitude lower bound."},
      "lon_max": {"type": "number", "description": "Longitude upper bound."},
      "stride": {"type": "integer", "description": "Take every Nth grid cell (default 1; raise it for wide boxes)."}}),
]


@app.list_tools()
async def list_tools() -> list[types.Tool]:
    return [
        types.Tool(name=name, description=description, inputSchema={"type": "object", "properties": props})
        for name, description, props in LIST_TOOLS_SPEC
    ]


# ----- tool dispatch ---------------------------------------------------------------


async def call_tool_implementation(name: str, arguments: dict) -> str:
    if name == "list_servers":
        lines = ["## Curated ERDDAP servers", ""]
        for nick, url in sorted(SERVERS.items()):
            lines.append(f"- {nick}  —  {url}")
        lines.append("")
        lines.append("Any other ERDDAP base URL also works: pass it as the server argument.")
        return "\n".join(lines)

    if name == "search_datasets":
        base = resolve_server(arguments.get("server"))
        query = (arguments.get("query") or "").strip()
        if not query or len(query) > 200:
            raise ValueError("query must be 1-200 characters of search keywords")
        limit = _clamp_int(arguments.get("limit"), 1, 100, 15)
        text = await erddap_get(
            base, "search/index.json",
            [("page", "1"), ("itemsPerPage", str(min(limit * 2, 500))), ("searchFor", query)],
            cacheable=True,
        )
        return format_search(parse_table(text), query, limit)

    if name == "dataset_info":
        base = resolve_server(arguments.get("server"))
        ds = _check_dataset_id(arguments.get("dataset_id"))
        text = await erddap_get(base, f"info/{ds}/index.json", None, cacheable=True)
        return format_dataset_info(ds, parse_info(text))

    if name == "query_tabledap":
        base = resolve_server(arguments.get("server"))
        ds = _check_dataset_id(arguments.get("dataset_id"))
        variables = arguments.get("variables")
        if not isinstance(variables, list):
            raise ValueError("variables must be a JSON array of variable names")
        time_min = _iso_arg(arguments, "time_min")
        time_max = _iso_arg(arguments, "time_max")
        lat_min = _opt_num(arguments, "lat_min")
        lat_max = _opt_num(arguments, "lat_max")
        lon_min = _opt_num(arguments, "lon_min")
        lon_max = _opt_num(arguments, "lon_max")
        if lat_min is not None and lat_max is not None and lat_min > lat_max:
            raise ValueError("lat_min must be <= lat_max")
        if lon_min is not None and lon_max is not None and lon_min > lon_max:
            raise ValueError("lon_min must be <= lon_max")
        constraints = arguments.get("constraints")
        if constraints is not None and not isinstance(constraints, dict):
            raise ValueError("constraints must be a JSON object of {variable: 'op value'}")
        distinct = bool(arguments.get("distinct", False))
        max_rows = _clamp_int(arguments.get("max_rows"), 1, ABS_MAX_ROWS, DEFAULT_MAX_ROWS)
        params = build_tabledap_query(
            variables, time_min, time_max, lat_min, lat_max, lon_min, lon_max, constraints, distinct
        )
        text = await erddap_get(base, f"tabledap/{ds}.json", params, cacheable=False)
        parsed = parse_table(text)
        if len(parsed["rows"]) > max_rows:
            parsed = {**parsed, "rows": parsed["rows"][:max_rows]}
        return format_table(parsed, f"{ds} ({base})", max_rows)

    if name == "query_griddap":
        base = resolve_server(arguments.get("server"))
        ds = _check_dataset_id(arguments.get("dataset_id"))
        variable = (arguments.get("variable") or "").strip()
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", variable):
            raise ValueError("variable must be a single dataset variable name")
        slices = build_griddap_slices(
            arguments.get("time"),
            _opt_num(arguments, "lat_min"), _opt_num(arguments, "lat_max"),
            _opt_num(arguments, "lon_min"), _opt_num(arguments, "lon_max"),
            arguments.get("depth"),
            arguments.get("stride") or DEFAULT_STRIDE,
        )
        params = [(f"{variable}{slices}", "")]
        text = await erddap_get(base, f"griddap/{ds}.json", params, cacheable=False)
        parsed = parse_table(text)
        return format_table(parsed, f"{ds} / {variable} ({base})", DEFAULT_MAX_ROWS)

    return f"Unknown tool: {name}"


def _iso_arg(arguments: dict, key: str) -> str | None:
    value = arguments.get(key)
    if value in (None, ""):
        return None
    if not re.fullmatch(r"[0-9TZ:+\-.]+", str(value)):
        raise ValueError(f"{key} must be an ISO timestamp like 2026-10-22T00:00:00Z")
    return str(value)


def _opt_num(arguments: dict, key: str) -> float | None:
    value = arguments.get(key)
    if value in (None, ""):
        return None
    return _num(value, key)


@app.call_tool()
async def call_tool(name: str, arguments: dict) -> list[TextContent]:
    try:
        text = await call_tool_implementation(name, arguments or {})
    except ValueError as e:
        text = f"Error: {e}"
    except Exception as e:
        text = f"Error: {type(e).__name__}: {e}"
    return [TextContent(type="text", text=text)]


async def _serve_stdio() -> None:
    async with stdio_server() as (read_stream, write_stream):
        await app.run(read_stream, write_stream, app.create_initialization_options())


def build_sse_app(message_path: str = "/messages/", sse_path: str = "/sse") -> Starlette:
    sse = SseServerTransport(message_path)

    async def handle_sse(request):
        async with sse.connect_sse(request.scope, request.receive, request._send) as streams:
            await app.run(streams[0], streams[1], app.create_initialization_options())

    return Starlette(
        routes=[Route(sse_path, handle_sse), Mount(message_path, app=sse.handle_post_message)],
    )


def build_streamable_http_app() -> Starlette:
    manager = StreamableHTTPSessionManager(app=app, json_response=True, stateless=True)

    async def handle_http(request):
        await manager.handle_request(request.scope, request.receive, request._send)

    return Starlette(
        routes=[Route("/mcp", handle_http, methods=["GET", "POST"], name="mcp")],
        lifespan=lambda app_ctx: manager.run(),
    )


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="erddap-mcp: ocean-data MCP server over ERDDAP")
    parser.add_argument("--transport", choices=["stdio", "sse", "http"], default="stdio")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()

    if args.transport == "stdio":
        import anyio
        anyio.run(_serve_stdio)
    else:
        import uvicorn
        http_app = build_sse_app() if args.transport == "sse" else build_streamable_http_app()
        uvicorn.run(http_app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
