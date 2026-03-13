# Prompt: Build `tap-noaa-gefs` — A Singer Tap for NOAA GEFS Ensemble Weather Forecast Data

## Goal
Build a production-grade Singer tap (Meltano SDK) that extracts historical weather ENSEMBLE forecast data from the NOAA Global Ensemble Forecast System (GEFS). GEFS runs 30 ensemble members + 1 control run, 4 times daily. The spread between ensemble members = forecast uncertainty, which is one of the most predictive features for weather-driven commodity trading.

**Why this matters:** A single GFS forecast says "it will be 25°F." GEFS says "our 31 models predict 15°F to 35°F with a mean of 25°F." The SPREAD (uncertainty) and how it changes between runs (revision of uncertainty) is highly predictive of energy price moves.

**This tap is architecturally identical to `tap-noaa-gfs`** but with the ensemble dimension added. Build it AFTER `tap-noaa-gfs` is working and reuse as much code as possible.

This is an extractor ONLY — no loader logic.

---

## Reference Codebases (MUST study these first)

1. **tap-noaa-gfs** (build this first!) — The sibling tap. Reuse:
   - GRIB2 download/parse pipeline
   - NOMADS URL building
   - Rate limiting, error handling
   - Config pattern, stream structure

2. **tap-fred** at `~/code/github/personal/tap-fred/` — Config, caching, error handling patterns
3. **tap-massive** at `~/code/github/personal/tap-massive/` — State management, partition patterns
4. **tap-fmp** at `~/code/github/personal/tap-fmp/` — Time slicing

---

## GEFS Data Architecture

### What GEFS Is
- Global Ensemble Forecast System — probabilistic weather forecasting
- **31 members**: 1 control (c00) + 30 perturbed members (p01-p30)
- Each member starts from a slightly different initial condition → produces a different forecast
- Runs 4 times daily: 00z, 06z, 12z, 18z UTC
- Forecast horizons: 0 to 384 hours (out to 16 days)
- Resolution: 0.25° for first 10 days, 0.5° for days 10-16
- Same variables as GFS: temperature, wind, precipitation, etc.

### Data Sources

**NOAA NOMADS (with server-side filtering):**
```
https://nomads.ncep.noaa.gov/cgi-bin/filter_gefs_atmos_0p25s.pl
```
- Allows filtering by variable, level, region (same as GFS NOMADS)
- Structure differs from GFS — separate directories per member
- Recent data only (~10 days)

**AWS S3:**
```
s3://noaa-gefs-pds/
```
- Web: https://noaa-gefs-pds.s3.amazonaws.com/index.html
- Structure: `gefs.YYYYMMDD/HH/atmos/pgrb2sp25/geXXX.tHHz.pgrb2s.0p25.fFFF`
  - `XXX` = member (c00, p01, p02, ..., p30)
  - `HH` = cycle (00, 06, 12, 18)
  - `FFF` = forecast hour
- Rolling ~30-60 day window

**NCEI Archive (historical):**
- For deep historical backfill

### Key Differences from GFS
1. **31 files per (run_date, cycle, forecast_hour)** instead of 1
2. **Output includes ensemble statistics**: mean, spread (std dev), min, max across members
3. **Much more data volume**: 31x more GRIB2 downloads than GFS
4. **The statistical output (mean + spread) is often more useful than individual members**

---

## Strategy: What to Extract

### Two Approaches

**Approach A (Recommended): Extract ensemble STATISTICS, not individual members**
- For each (run_date, cycle, forecast_hour, lat, lon, variable):
  - Download all 31 member files
  - Compute: mean, std (spread), min, max, median, p10, p25, p75, p90
  - Emit ONE record with the statistics
- **Pros**: 1 record instead of 31. Much less output data. Statistics are what you actually use.
- **Cons**: Lose individual member info. More compute during extraction.

**Approach B: Extract individual members**
- Emit 31 records per grid point (one per member)
- Let downstream compute statistics
- **Pros**: More flexible
- **Cons**: 31x data volume. Usually not needed.

**Default to Approach A** with a config option to switch to Approach B.

### Variables (same as GFS)
| Variable | GRIB2 Name | Level | Why |
|----------|-----------|-------|-----|
| Temperature | TMP | 2m above ground | HDD/CDD uncertainty |
| U-Wind | UGRD | 10m above ground | Wind uncertainty |
| V-Wind | VGRD | 10m above ground | Wind uncertainty |
| Precipitation | APCP | surface | Precip uncertainty |

### Geographic Region
Same CONUS bounding box as GFS: 24-50°N, 125-66°W

---

## Directory Structure

```
tap-noaa-gefs/
├── tap_noaa_gefs/
│   ├── __init__.py
│   ├── __main__.py             # TapNOAAGEFS.cli()
│   ├── tap.py                  # Main Tap class, config, stream registration
│   ├── client.py               # GEFSStream base class, multi-member download
│   ├── grib_parser.py          # GRIB2 parsing (reuse from tap-noaa-gfs if possible)
│   ├── ensemble_stats.py       # Compute ensemble statistics from member arrays
│   ├── helpers.py              # Coordinate helpers, URL builders
│   └── streams/
│       ├── __init__.py
│       └── forecast_streams.py  # Ensemble forecast data extraction
├── tests/
│   ├── __init__.py
│   └── test_core.py
├── pyproject.toml
├── meltano.yml
└── README.md
```

---

## Implementation Requirements

### 1. Tap Class (`tap.py`)

```python
class TapNOAAGEFS(Tap):
    name = "tap-noaa-gefs"
```

**Config Properties (extends GFS config):**
- All GFS config properties PLUS:
- `members` (ArrayType(StringType), default ["*"]) — Which members. `["*"]` = all 31. `["c00", "p01", "p02"]` = specific ones. Only relevant for Approach B.
- `output_mode` (StringType, default "statistics") — `"statistics"` (Approach A) or `"members"` (Approach B)
- `statistics` (ArrayType(StringType), default ["mean", "std", "min", "max", "median", "p10", "p90"]) — Which stats to compute. Only for `output_mode: "statistics"`.
- `max_concurrent_downloads` (IntegerType, default 4) — Parallel member downloads within a single forecast hour

### 2. Ensemble Statistics (`ensemble_stats.py`)

```python
import numpy as np

class EnsembleStatistics:
    """Compute ensemble statistics from member values."""

    @staticmethod
    def compute(member_values: list[float], statistics: list[str]) -> dict:
        """
        Compute requested statistics from ensemble member values.

        Args:
            member_values: List of values from each ensemble member [v_c00, v_p01, ..., v_p30]
            statistics: Which stats to compute ["mean", "std", "min", "max", "median", "p10", "p90"]

        Returns:
            {"mean": 275.3, "std": 2.1, "min": 270.1, "max": 280.5, ...}
        """
        arr = np.array([v for v in member_values if v is not None and not np.isnan(v)])
        if len(arr) == 0:
            return {stat: None for stat in statistics}

        result = {}
        for stat in statistics:
            if stat == "mean":
                result["mean"] = round(float(np.mean(arr)), 4)
            elif stat == "std":
                result["std"] = round(float(np.std(arr, ddof=0)), 4)
            elif stat == "min":
                result["min"] = round(float(np.min(arr)), 4)
            elif stat == "max":
                result["max"] = round(float(np.max(arr)), 4)
            elif stat == "median":
                result["median"] = round(float(np.median(arr)), 4)
            elif stat.startswith("p"):
                percentile = int(stat[1:])
                result[stat] = round(float(np.percentile(arr, percentile)), 4)
        result["n_members"] = len(arr)
        return result
```

### 3. Multi-Member Download Pipeline (Parallel)

The key difference from GFS: you must download 31 GRIB2 files for the same forecast hour and combine them. **Use `ThreadPoolExecutor` to download all 31 members concurrently** — this is I/O-bound work that benefits enormously from parallelism.

The Singer protocol only requires sequential **yielding** of records. All internal I/O can be parallel.

```python
from concurrent.futures import ThreadPoolExecutor, as_completed

def _download_all_members(self, run_date: str, cycle: str, forecast_hour: int) -> dict[str, list[dict]]:
    """Download and parse GRIB2 files for all 31 ensemble members in parallel.

    Returns: {"c00": [records...], "p01": [records...], ...}
    """
    members = ["c00"] + [f"p{i:02d}" for i in range(1, 31)]
    results = {}

    max_workers = self.config.get("max_concurrent_downloads", 8)
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {
            pool.submit(self._download_and_parse_member, run_date, cycle, forecast_hour, member): member
            for member in members
        }
        for future in as_completed(futures):
            member = futures[future]
            try:
                results[member] = future.result()
            except requests.exceptions.HTTPError as e:
                if e.response and e.response.status_code == 404:
                    logging.warning(f"GEFS member {member} missing for {run_date}/{cycle}/f{forecast_hour:03d}")
                else:
                    raise

    return results

def _download_and_parse_member(self, run_date, cycle, forecast_hour, member):
    """Download one member GRIB2, parse, return records, cleanup."""
    url = self._build_member_url(run_date, cycle, forecast_hour, member)
    dest = os.path.join(self._temp_dir, f"{run_date}_{cycle}_{forecast_hour:03d}_{member}.grib2")
    try:
        self._download_grib_file(url, dest)
        parser = GRIBParser()
        return parser.parse_grib_file(dest, self.config["variables"], self.config["bounding_box"],
                                       run_date, cycle, forecast_hour)
    finally:
        if os.path.exists(dest):
            os.remove(dest)
```

**Why parallel matters here**: Downloading 31 files sequentially at ~5MB each with network latency = minutes. With 8 concurrent workers = seconds. The ensemble statistics computation after all members arrive is fast (numpy array ops). This gives ~8x speedup on the bottleneck step.

**Also parallelize across forecast hours**: Within a single (run_date, cycle) partition, use a SECOND level of parallelism to process multiple forecast hours concurrently:

```python
def get_records(self, context):
    """Process all forecast hours for this run, yielding records sequentially."""
    run_date = context["run_date"]
    cycle = context["cycle"]
    forecast_hours = self.config.get("forecast_hours", [0, 24, 48, 72, 120])

    # Process forecast hours sequentially, but within each, download members in parallel
    for fh in forecast_hours:
        member_data = self._download_all_members(run_date, cycle, fh)  # parallel internally
        if self.config.get("output_mode") == "statistics":
            yield from self._compute_and_yield_statistics(member_data, run_date, cycle, fh)
        else:
            yield from self._yield_individual_members(member_data, run_date, cycle, fh)
```

**NOMADS URL for GEFS (different path pattern than GFS):**
```python
def _build_member_url(self, run_date: str, cycle: str, forecast_hour: int, member: str) -> str:
    base = self.config["nomads_url"]
    date_str = run_date.replace("-", "")
    # GEFS NOMADS path structure
    params = {
        "file": f"ge{member}.t{cycle}z.pgrb2s.0p25.f{forecast_hour:03d}",
        "dir": f"/gefs.{date_str}/{cycle}/atmos/pgrb2sp25",
    }
    # Add variable/level/region filters (same as GFS)
    for var in self.config.get("variables", ["TMP"]):
        params[f"var_{var}"] = "on"
    for level in self.config.get("levels", []):
        params[f"lev_{level.replace(' ', '_')}"] = "on"
    bb = self.config.get("bounding_box", {})
    if bb:
        params.update({"subregion": "", "leftlon": bb["west"], "rightlon": bb["east"],
                       "toplat": bb["north"], "bottomlat": bb["south"]})
    return base + "?" + urlencode(params)
```

### 4. Streams

**Stream 1 (statistics mode): `EnsembleStatisticsStream`**
- Partitioned by: (run_date, cycle, forecast_hour) — same as GFS
- For each partition:
  1. Download all 31 member GRIB2 files
  2. Parse each with GRIBParser
  3. For each (lat, lon, variable), collect values across members
  4. Compute ensemble statistics
  5. Emit ONE record per (lat, lon, variable) with embedded stats
  6. Cleanup temp files
- Primary keys: `["run_date", "cycle", "forecast_hour", "latitude", "longitude", "variable"]`
- Replication key: `"run_date"`
- Schema:
  ```python
  schema = th.PropertiesList(
      th.Property("run_date", th.StringType, required=True),
      th.Property("cycle", th.StringType, required=True),
      th.Property("forecast_hour", th.IntegerType, required=True),
      th.Property("valid_time", th.DateTimeType, required=True),
      th.Property("latitude", th.NumberType, required=True),
      th.Property("longitude", th.NumberType, required=True),
      th.Property("variable", th.StringType, required=True),
      th.Property("level", th.StringType),
      th.Property("units", th.StringType),
      th.Property("mean", th.NumberType),
      th.Property("std", th.NumberType),
      th.Property("min", th.NumberType),
      th.Property("max", th.NumberType),
      th.Property("median", th.NumberType),
      th.Property("p10", th.NumberType),
      th.Property("p90", th.NumberType),
      th.Property("n_members", th.IntegerType),  # How many members had data (ideally 31)
  ).to_dict()
  ```

**Stream 2 (members mode): `EnsembleMembersStream`**
- Same partitioning as above
- Emits 31 records per (lat, lon, variable) — one per member
- Schema adds: `member` (StringType) — "c00", "p01", ..., "p30"
- Only created when `output_mode: "members"`
- Schema:
  ```python
  schema = th.PropertiesList(
      th.Property("run_date", th.StringType, required=True),
      th.Property("cycle", th.StringType, required=True),
      th.Property("forecast_hour", th.IntegerType, required=True),
      th.Property("valid_time", th.DateTimeType, required=True),
      th.Property("latitude", th.NumberType, required=True),
      th.Property("longitude", th.NumberType, required=True),
      th.Property("variable", th.StringType, required=True),
      th.Property("level", th.StringType),
      th.Property("member", th.StringType, required=True),  # "c00", "p01", ..., "p30"
      th.Property("value", th.NumberType),
      th.Property("units", th.StringType),
  ).to_dict()
  ```

### 5. Key Considerations

**Data Volume (31x GFS):**
- Statistics mode: Same record count as GFS (just wider rows with stats columns)
- Members mode: 31x GFS record count
- Download volume: 31 GRIB2 files per partition instead of 1
- With NOMADS filtering + CONUS + selected variables: ~5MB × 31 = ~155MB per forecast hour
- 4 cycles × 12 forecast hours × 365 days = ~17,520 partitions/year × 155MB = ~2.7TB download/year
- **This is why you should reduce cycles (["00", "12"]) and forecast hours for initial builds**

**Practical Configuration for MVP:**
```yaml
cycles: ["00", "12"]                              # 2 runs/day, not 4
forecast_hours: [0, 24, 48, 72, 120, 240]         # 6 horizons, not 12
variables: ["TMP", "APCP"]                         # 2 variables, not 5
grid_step: 4                                       # 1° resolution
output_mode: "statistics"                          # Stats only, not all 31 members
```
This reduces downloads by ~90% while preserving the ensemble uncertainty signal.

**Missing Members:**
- Sometimes individual ensemble members fail or are delayed
- If <25 of 31 members available, log WARNING but still compute stats from what's there
- Record `n_members` so downstream can filter by data quality

**NOMADS vs S3 URL Differences:**
- GEFS NOMADS uses different URL pattern than GFS
- GEFS on S3 uses different directory structure
- Abstract URL building so source can be swapped

### 6. pyproject.toml

```toml
[project]
name = "tap-noaa-gefs"
version = "0.0.1"
description = "Singer tap for NOAA GEFS ensemble weather forecast data (probabilistic weather)"
requires-python = ">=3.10,<4.0"

dependencies = [
    "singer-sdk~=0.53.5",
    "requests~=2.32.3",
    "backoff>=2.2.1,<3.0.0",
    "cfgrib>=0.9.10",
    "xarray>=2024.1.0",
    "eccodes>=1.6.0",
    "numpy>=1.26.0",
]

[project.scripts]
tap-noaa-gefs = "tap_noaa_gefs.tap:TapNOAAGEFS.cli"

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"
```

### 7. meltano.yml

```yaml
version: 1
send_anonymous_usage_stats: false
project_id: "tap-noaa-gefs"

plugins:
  extractors:
  - name: tap-noaa-gefs
    namespace: tap_noaa_gefs
    pip_url: -e .
    capabilities:
      - state
      - catalog
      - discover
      - about
      - stream-maps
    settings:
      - name: source
        kind: string
      - name: start_date
        kind: date_iso8601
      - name: end_date
        kind: date_iso8601
      - name: cycles
        kind: array
      - name: forecast_hours
        kind: array
      - name: variables
        kind: array
      - name: members
        kind: array
      - name: output_mode
        kind: string
      - name: statistics
        kind: array
      - name: bounding_box
        kind: object
      - name: grid_step
        kind: integer
      - name: max_requests_per_minute
        kind: integer
      - name: max_concurrent_downloads
        kind: integer
      - name: strict_mode
        kind: boolean
    select:
      - ensemble_statistics.*
    config:
      source: "nomads"
      start_date: "2024-01-01"
      cycles: ["00", "12"]
      forecast_hours: [0, 24, 48, 72, 120, 240]
      variables: ["TMP", "UGRD", "VGRD", "APCP"]
      output_mode: "statistics"
      statistics: ["mean", "std", "min", "max", "p10", "p90"]
      bounding_box:
        north: 50
        south: 24
        west: -125
        east: -66
      grid_step: 4
      max_requests_per_minute: 10
      max_concurrent_downloads: 4

  loaders:
  - name: target-jsonl
    variant: andyh1203
    pip_url: target-jsonl
```

---

## Critical Rules

1. **Build AFTER tap-noaa-gfs works.** Reuse GRIBParser and download infrastructure.
2. **31 downloads per partition.** Rate limit accordingly (10 req/min for NOMADS).
3. **Statistics mode by default.** Mean + spread captures 90% of the useful signal.
4. **Track n_members.** If <25 members, flag data quality.
5. **GEFS NOMADS URL differs from GFS.** Different path structure, different file naming.
6. **GRIB2 longitude 0-360.** Same conversion as GFS.
7. **Delete temp files aggressively.** 31 files per partition adds up fast.
8. **Temperature in Kelvin.** Output as-is.
9. **Use UV** for all Python execution.
10. **ALL imports at top of file.** No inline imports.
