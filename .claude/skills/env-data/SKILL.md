---
name: env-data
description: >
  Retrieve environmental data (weather, soil, streamflow, satellite, biodiversity) for field
  sample locations or a monitoring-site bounding box. Use when a user wants to enrich sample
  metadata with climate, soil, or atmospheric context, or when they ask about environmental
  conditions at a specific place and time. Supports GROW/WHONDRS samples already in BERDL and
  new datasets. Calls env-data-mcp MCP tools for data retrieval; handles Lakehouse logging.
allowed-tools: Bash, Read, Write, Edit
user-invocable: true
---

# env-data Skill

## Step 0: Environment Check

Run before anything else:

```bash
python scripts/berdl_env.py --check
```

- **off-cluster**: use file-based GROW data; log to `~/.beril/env_query_log.jsonl`
- **on-cluster** (BERDL JupyterHub): load GROW via Spark SQL; prefer pre-ingested `refdata_env_*`
  Lakehouse tables over live MCP calls; log to `kbase_ops.env_query_log` Delta table

---

## Tool Selection

### Priority order for environmental data

1. **Check Lakehouse first** (on-cluster only — faster, reproducible, no external call):
   ```python
   spark.sql("SHOW TABLES IN refdata_env")
   # Look for: refdata_env_nasa_power, refdata_env_ssurgo, refdata_env_soilgrids, etc.
   ```
   If the table exists and covers the requested date range and location → use it.

2. **If not in Lakehouse** → call the appropriate `env-data-mcp` tool (see matrix below).

3. **US government sources** (FEMA flood zones, USGS streamflow/elevation, EPA Superfund/water
   quality, NOAA rainfall/IDF, USDA soils, USFWS wetlands/species, Census, NHD watersheds) →
   use the **`geotap`** MCP server. Requires `GEOTAP_API_KEY` — register free at
   https://geotapdata.com/developers. `env-data-mcp` does **not** duplicate GeoTap coverage.

### `env-data-mcp` Tool selection matrix

| Need | Tool(s) |
|---|---|
| Daily weather at a point | `nasa_power_query` |
| Daily weather over a bbox | `nasa_power_bbox_query` |
| US soil properties | `ssurgo_query` / `ssurgo_bbox_query` |
| Global soil properties | `soilgrids_query` / `soilgrids_bbox_query` |
| Species occurrences | `gbif_occurrences` / `gbif_bbox_occurrences` |
| Atmospheric CO / NO₂ / CH₄ columns | `sentinel5p_query` / `sentinel5p_bbox_query` |
| XCO₂ column (needs `EARTHDATA_TOKEN`) | `oco2_query` / `oco2_bbox_query` |
| Mineral identification (needs `EARTHDATA_TOKEN`) | `emit_query` / `emit_bbox_query` |
| Surface air quality (needs `OPENAQ_API_KEY`) | `openaq_query` / `openaq_bbox_query` |
| DOE field datasets (needs `ESSDIVE_TOKEN`) | `essdive_query` / `essdive_bbox_query` |

### Auth-gated sources

The server returns `_meta.auth_present: false` and `_meta.success: false` when a required token
is absent — it never raises an unhandled exception. When `auth_present` is false, skip the source
for that run and note the missing credential:

| Variable | Source | Register at |
|---|---|---|
| `EARTHDATA_TOKEN` | OCO-2, EMIT | https://urs.earthdata.nasa.gov/ → Profile → Generate Token |
| `OPENAQ_API_KEY` | OpenAQ | https://explore.openaq.org/ → Account → API Keys |
| `ESSDIVE_TOKEN` | ESS-DIVE | https://data.ess-dive.lbl.gov/ → Account → API Tokens |

---

## Pattern 1 — Point Enrichment (lat/lon + date per sample)

Use this pattern whenever you have a table of discrete samples with coordinates and a
collection date. The goal is to attach environmental context (weather, soil, atmospheric
conditions, biodiversity, etc.) to each sample at the time and place it was collected.

**Typical inputs**: any DataFrame with `Latitude`, `Longitude`, and `Date` columns — field
samples, sediment cores, water samples, sensor deployments, etc.

**Example source — GROW/WHONDRS** (on-cluster via Spark SQL):

```python
grow_df = spark.sql("""
    SELECT SampleName, Date, Latitude, Longitude
    FROM msyscolo_grow.growdb_sample_metadata
""").toPandas()
```

**Example source — bundled CSV** (off-cluster, any dataset):

```python
import pandas as pd

samples_df = pd.read_csv(
    "data/my_samples.csv",   # must have Latitude, Longitude, Date columns
    na_values=["NULL"],
).dropna(subset=["Latitude", "Longitude"])
```

`data/grow_locations.txt` is a ready-made example (163 GROW/WHONDRS samples, plain CSV).

Use `Date` (truncated to `YYYY-MM-DD`) as both `start_date` and `end_date` for single-day
point-sample enrichment.

---

## Agentic Workflow — Point Enrichment

Apply this loop to any sample DataFrame with `Latitude`, `Longitude`, and `Date` columns
(e.g. GROW/WHONDRS samples, sensor deployments, field cores).

**Step 1 — select tools for the research question** (see Tool Selection Matrix above):

| Research question | Suggested point tools |
|---|---|
| Climate / water budget | `nasa_power_query` |
| Soil properties (global) | `soilgrids_query` |
| Soil properties (US only) | `ssurgo_query` |
| Atmospheric trace gases | `sentinel5p_query`, `oco2_query`\* |
| Surface air quality | `openaq_query`\* |
| Species / biodiversity context | `gbif_occurrences` |
| Mineral / surface composition | `emit_query`\* |
| DOE field metadata | `essdive_query`\* |

\* = requires credential (see Auth-gated sources above)

**Step 2 — query loop** (add/replace calls to match your selected tools):

```python
import pandas as pd

results = []
for _, row in samples_df.iterrows():
    lat  = float(row["Latitude"])
    lon  = float(row["Longitude"])
    date = str(row["Date"])[:10]

    # --- add or replace tool calls to match your research question ---
    weather = nasa_power_query(latitude=lat, longitude=lon, start_date=date, end_date=date)
    soil    = soilgrids_query(latitude=lat, longitude=lon)
    # atm   = sentinel5p_query(latitude=lat, longitude=lon, start_date=date, end_date=date, product="CO")
    # air   = openaq_query(latitude=lat, longitude=lon, start_date=date, end_date=date)
    # bio   = gbif_occurrences(latitude=lat, longitude=lon, radius_km=10)
    # -----------------------------------------------------------------

    for res in [weather, soil]:   # extend this list to match active calls above
        log_env_query(res["_meta"])

    record = {"sample_name": row["SampleName"], "date": date, "lat": lat, "lon": lon}
    for res in [weather, soil]:
        if res["_meta"]["success"] and res["data"]:
            record.update(res["data"][0] if isinstance(res["data"], list) else res["data"])
    results.append(record)

enriched_df = pd.DataFrame(results)
```

---

## Pattern 2 — Bbox Window Query (area + time range)

Use this pattern when you have a monitoring site, field station, or region of interest and
want a time-series of environmental variables over it. Supply a bounding box and a date
window; the tools return one aggregated record per day (or per satellite overpass).

**Bbox sizing note**: satellite products like Sentinel-5P TROPOMI have pixel resolutions of
3–7 km. Use at least ±0.05° (≈5 km) around your site centroid; ±0.1° is safer for reliable
daily coverage.

## Agentic Workflow — Bbox Window Query

**Step 1 — select tools for the research question** (see Tool Selection Matrix above):

| Research question | Suggested bbox tools |
|---|---|
| Regional climate / hydrology | `nasa_power_bbox_query` |
| Soil variability across site | `soilgrids_bbox_query`, `ssurgo_bbox_query` |
| Atmospheric column (CO, NO₂, CH₄) | `sentinel5p_bbox_query` |
| XCO₂ flux monitoring | `oco2_bbox_query`\* |
| Surface mineralogy | `emit_bbox_query`\* |
| Air quality / pollution event | `openaq_bbox_query`\* |
| Biodiversity over region | `gbif_bbox_occurrences` |
| DOE datasets intersecting bbox | `essdive_bbox_query`\* |

\* = requires credential (see Auth-gated sources above)

**Step 2 — query** (add/replace calls to match your selected tools).
Example: PNNL Richland WA, May 2023 — substitute your own centroid and window:

```python
# Define site bbox — expand enough to capture satellite pixels (≥ ±0.05°)
center_lat, center_lon = 46.2516, -119.7286   # e.g. PNNL Richland WA
delta = 0.1  # degrees (~11 km)
min_lat, max_lat = center_lat - delta, center_lat + delta
min_lon, max_lon = center_lon - delta, center_lon + delta
start_date, end_date = "2023-05-01", "2023-06-01"

bbox_kwargs = dict(min_lat=min_lat, max_lat=max_lat, min_lon=min_lon, max_lon=max_lon,
                   start_date=start_date, end_date=end_date)

# --- add or replace tool calls to match your research question ---
weather = nasa_power_bbox_query(**bbox_kwargs)
atm     = sentinel5p_bbox_query(**bbox_kwargs, product="CO")
# soil  = soilgrids_bbox_query(**bbox_kwargs)
# xco2  = oco2_bbox_query(**bbox_kwargs)
# air   = openaq_bbox_query(**bbox_kwargs)
# -----------------------------------------------------------------

for res in [weather, atm]:   # extend to match active calls above
    log_env_query(res["_meta"])
```

---

## Response Schema

Every `env-data-mcp` tool returns:

```json
{
  "data": [ ...records... ],
  "_meta": {
    "source": "nasa_power",
    "rows_returned": 3,
    "latency_s": 1.4,
    "auth_required": false,
    "auth_present": true,
    "success": true,
    "error": null,
    "license": "...",
    "license_url": "...",
    "variable_info": {"T2M": {"description": "Air temperature at 2 m", "units": "C"}},
    "query_params": {"latitude": 46.253, "longitude": -119.477, "start_date": "2023-05-01"}
  }
}
```

`_meta.query_params` contains the exact resolved inputs so any result can be reproduced.

---

## Usage Logging

See [`modules/logging.md`](modules/logging.md) for the full logging implementation.

**Rule**: log every call — both successes (`success: true`) and failures — so auth friction and
service outages are visible in the usage log.

```python
log_env_query(result["_meta"])   # always call this after every MCP tool call
```

---

## Local Verification (Step 3 — no Lakehouse needed)

### Sanity-check the server

If you have the repo cloned locally:

```bash
cd ~/git-repos/env-data-mcp   # or wherever you cloned it
uv run pytest tests/unit/ -q   # ~288 tests, ~1 s, no network
```

### Live call via MCP client

```python
import asyncio, json
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

async def main():
    params = StdioServerParameters(
        command="uvx",
        args=["--from", "git+https://github.com/cohere-llc/env-data-mcp.git", "env-data-mcp"],
    )
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            result = await session.call_tool(
                "nasa_power_query",
                arguments={"latitude": 46.253, "longitude": -119.477,
                           "start_date": "2023-05-01", "end_date": "2023-05-03"},
            )
            print(json.dumps(result, indent=2))

asyncio.run(main())
```

Expected: 3 daily records with `T2M`, `PRECTOTCORR`, etc., and `_meta.success: true`.

### Verify the off-cluster log

```bash
cat ~/.beril/env_query_log.jsonl | python3 -c "
import sys, json
for line in sys.stdin:
    r = json.loads(line)
    print(r.get('source'), r.get('success'), r.get('rows_returned'), r.get('latency_s'))
"
```

---

## Lakehouse Verification (Step 4 — on-cluster only)

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

# Load one GROW sample
sample = spark.sql("""
    SELECT SampleName, Date, Latitude, Longitude
    FROM msyscolo_grow.growdb_sample_metadata
    LIMIT 1
""").first()

lat, lon, date = float(sample.Latitude), float(sample.Longitude), str(sample.Date)[:10]

# Call the source module directly (avoids needing the MCP server running in-cluster)
# Requires: pip install git+https://github.com/cohere-llc/env-data-mcp.git
from env_data_mcp.sources.nasa_power import nasa_power_query

result = nasa_power_query(latitude=lat, longitude=lon, start_date=date, end_date=date)
print(result["_meta"])
```

Then log and verify:

```python
from modules.logging import log_env_query
log_env_query(result["_meta"])
spark.sql("""
    SELECT source, success, rows_returned, logged_at
    FROM kbase_ops.env_query_log
    ORDER BY logged_at DESC LIMIT 5
""").show()
```
