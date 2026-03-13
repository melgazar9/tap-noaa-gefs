# tap-noaa-gefs

Singer tap for [NOAA GEFS](https://www.ncei.noaa.gov/products/weather-climate-models/global-ensemble-forecast) (Global Ensemble Forecast System) ensemble weather forecast data.

Built with the [Meltano Singer SDK](https://sdk.meltano.com).

## What is GEFS?

GEFS is NOAA's probabilistic weather forecast model. It runs **31 ensemble members** (1 control + 30 perturbed) **4 times daily** (00z, 06z, 12z, 18z UTC), producing forecasts out to 10 days at 0.25-degree resolution.

The spread between ensemble members quantifies **forecast uncertainty** — a key signal for weather-driven commodity trading (natural gas, crude oil, electricity).

## Output Modes

### Statistics Mode (default, recommended)

Aggregates all 31 members into per-grid-point statistics. One record per (run_date, cycle, forecast_hour, latitude, longitude, variable):

```json
{
  "run_date": "2026-03-13",
  "cycle": "00",
  "forecast_hour": 24,
  "valid_time": "2026-03-14T00:00:00+00:00",
  "latitude": 40.0,
  "longitude": -74.0,
  "variable": "t2m",
  "level": "2 m above ground",
  "units": "K",
  "mean": 275.3019,
  "std": 2.1043,
  "min": 270.1,
  "max": 280.5,
  "p10": 272.5,
  "p90": 278.1,
  "n_members": 31
}
```

### Members Mode

Emits individual member values (31x data volume). Enable with `output_mode: members`.

## Data Sources

| Source | Retention | Server-Side Filtering | Notes |
|--------|-----------|----------------------|-------|
| **NOMADS** (default) | ~4-10 days | Yes (variable, level, region) | Recommended for recent data |
| **AWS S3** | ~30-60 days | No (full global files) | Fallback for recent history |

## Prerequisites

The `eccodes` system library is required for GRIB2 parsing:

```bash
# macOS
brew install eccodes

# Ubuntu/Debian
apt-get install libeccodes-dev

# Conda
conda install -c conda-forge eccodes
```

## Installation

```bash
# From source
uv tool install -e .

# Or with Meltano
meltano install
```

## Configuration

### Required Settings

| Setting | Type | Description |
|---------|------|-------------|
| `start_date` | string | First forecast run date (YYYY-MM-DD) |

### Optional Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `end_date` | string | today | Last forecast run date |
| `source` | string | `nomads` | Data source: `nomads` or `aws_s3` |
| `cycles` | array | `["00", "12"]` | Forecast cycles (00, 06, 12, 18) |
| `forecast_hours` | array | `[0, 24, 48, 72, 120, 240]` | Forecast hours (0-240, 3-hour intervals) |
| `variables` | array | `["TMP", "UGRD", "VGRD", "APCP"]` | GRIB2 variables for NOMADS filtering |
| `levels` | array | `["2 m above ground", "10 m above ground", "surface"]` | GRIB2 levels |
| `bounding_box` | object | CONUS (24-50N, 125-66W) | Geographic filter: `{north, south, east, west}` |
| `grid_step` | integer | `4` | Extract every Nth grid point (1=full 0.25deg, 4=1deg) |
| `output_mode` | string | `statistics` | `statistics` or `members` |
| `members` | array | `["*"]` | Which members (`["*"]` = all 31, or explicit list) |
| `statistics` | array | `["mean", "std", "min", "max", "p10", "p90"]` | Stats to compute |
| `max_requests_per_minute` | integer | `10` | NOMADS rate limit |
| `max_concurrent_downloads` | integer | `4` | Parallel member downloads per forecast hour |
| `strict_mode` | boolean | `false` | Raise on errors vs skip and log |

### Variables

NOMADS filter names are used in config. The GRIB2 ecCodes short names appear in output:

| Config Name | Output Name | Level | Description |
|-------------|-------------|-------|-------------|
| `TMP` | `t2m` | 2 m above ground | 2-meter temperature (Kelvin) |
| `UGRD` | `u10` | 10 m above ground | 10-meter U-wind component (m/s) |
| `VGRD` | `v10` | 10 m above ground | 10-meter V-wind component (m/s) |
| `APCP` | `tp` | surface | Total precipitation (kg/m^2) |

### No Authentication Required

NOAA data is publicly accessible. No API key needed.

## Usage

### With Meltano

```bash
meltano install
meltano el tap-noaa-gefs target-jsonl
```

### Standalone

```bash
# Discover available streams
tap-noaa-gefs --config config.json --discover

# Run extraction
tap-noaa-gefs --config config.json

# With environment variables
TAP_NOAA_GEFS_START_DATE=2026-03-10 tap-noaa-gefs --config=ENV
```

### Example Config

```json
{
  "start_date": "2026-03-10",
  "end_date": "2026-03-13",
  "cycles": ["00", "12"],
  "forecast_hours": [0, 24, 48, 72, 120, 240],
  "variables": ["TMP", "UGRD", "VGRD", "APCP"],
  "output_mode": "statistics",
  "grid_step": 4,
  "max_requests_per_minute": 10
}
```

## Architecture

```
tap_noaa_gefs/
├── tap.py                  # TapNOAAGEFS class, config schema
├── client.py               # GEFSBaseStream: download, parse, rate limit, parallel I/O
├── grib_parser.py          # GRIB2 parsing via cfgrib/xarray (vectorized)
├── ensemble_stats.py       # Numpy-based ensemble statistics
├── helpers.py              # URL builders (NOMADS/S3), date utilities
└── streams/
    └── forecast_streams.py # EnsembleStatisticsStream, EnsembleMembersStream
```

Key design decisions:

- Extends `Stream` (not `RESTStream`) since data comes from GRIB2 binary file downloads
- Partitioned by (run_date, cycle); forecast hours processed sequentially within each partition
- Ensemble member downloads parallelized via `ThreadPoolExecutor` (I/O-bound)
- GRIB2 parsing uses `cfgrib`/`xarray` with pandas vectorized operations (no nested Python loops)
- NOMADS server-side filtering reduces download size from ~300MB to ~5MB per file
- Temp GRIB2 files deleted immediately after parsing

## Data Volume Estimates

With default config (2 cycles, 6 forecast hours, 4 variables, grid_step=4):

| Component | Count |
|-----------|-------|
| Grid points (CONUS @ 1deg) | ~1,600 |
| Variables | 4 |
| Forecast hours per partition | 6 |
| Members downloaded | 31 |
| Records per day (statistics mode) | ~38,400 |
| GRIB2 downloads per day | 372 |

## Development

```bash
# Install with dev dependencies
uv sync --group dev --group typing

# Run tests
uv run pytest

# Type checking
uv run mypy tap_noaa_gefs/ tests/
uv run ty check tap_noaa_gefs/ tests/

# Linting
ruff check tap_noaa_gefs/ tests/
```

## SDK Dev Guide

See the [Singer SDK dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more on developing Singer taps.
