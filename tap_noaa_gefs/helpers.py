"""Utility functions for tap-noaa-gefs.

URL builders for NOMADS and AWS S3, date range generation,
and forecast valid time computation.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlencode


def build_nomads_gefs_url(
    nomads_base_url: str,
    run_date: str,
    cycle: str,
    forecast_hour: int,
    member: str,
    variables: list[str],
    levels: list[str],
    bounding_box: dict | None = None,
) -> str:
    """Build a NOMADS GEFS filter URL for a specific ensemble member file.

    NOMADS provides server-side filtering by variable, level, and geographic region,
    reducing download size from ~300MB to ~5MB per request.

    URL pattern verified against live NOMADS endpoint:
    https://nomads.ncep.noaa.gov/cgi-bin/filter_gefs_atmos_0p25s.pl

    Args:
        nomads_base_url: NOMADS filter endpoint URL.
        run_date: Model run date as YYYY-MM-DD.
        cycle: Forecast cycle hour (00, 06, 12, 18).
        forecast_hour: Forecast hour (0-240).
        member: Ensemble member ID (c00, p01-p30).
        variables: GRIB2 variable names (e.g. ["TMP", "UGRD"]).
        levels: Level descriptions (e.g. ["2 m above ground", "surface"]).
        bounding_box: Geographic filter with north/south/east/west keys.

    Returns:
        Complete NOMADS filter URL with query parameters.
    """
    date_str = run_date.replace("-", "")

    params: dict[str, str | int | float] = {
        "file": f"ge{member}.t{cycle}z.pgrb2s.0p25.f{forecast_hour:03d}",
        "dir": f"/gefs.{date_str}/{cycle}/atmos/pgrb2sp25",
    }

    for var in variables:
        params[f"var_{var}"] = "on"

    for level in levels:
        level_key = f"lev_{level.replace(' ', '_')}"
        params[level_key] = "on"

    if bounding_box:
        params["subregion"] = ""
        params["leftlon"] = bounding_box["west"]
        params["rightlon"] = bounding_box["east"]
        params["toplat"] = bounding_box["north"]
        params["bottomlat"] = bounding_box["south"]

    return nomads_base_url + "?" + urlencode(params)


def build_s3_gefs_url(
    run_date: str,
    cycle: str,
    forecast_hour: int,
    member: str,
) -> str:
    """Build an AWS S3 URL for a GEFS ensemble member GRIB2 file.

    S3 bucket: noaa-gefs-pds (public, no auth required).
    Path structure: gefs.YYYYMMDD/HH/atmos/pgrb2sp25/geXXX.tHHz.pgrb2s.0p25.fFFF

    Note: S3 files are NOT server-side filtered. Full global data is downloaded.
    S3 has ~30-60 day rolling window of data availability.

    Args:
        run_date: Model run date as YYYY-MM-DD.
        cycle: Forecast cycle hour (00, 06, 12, 18).
        forecast_hour: Forecast hour (0-240).
        member: Ensemble member ID (c00, p01-p30).

    Returns:
        Complete S3 HTTPS URL.
    """
    date_str = run_date.replace("-", "")
    return (
        f"https://noaa-gefs-pds.s3.amazonaws.com/"
        f"gefs.{date_str}/{cycle}/atmos/pgrb2sp25/"
        f"ge{member}.t{cycle}z.pgrb2s.0p25.f{forecast_hour:03d}"
    )


def compute_valid_time(run_date: str, cycle: str, forecast_hour: int) -> str:
    """Compute the valid forecast time from run date, cycle, and forecast hour.

    valid_time = run_date at cycle hour UTC + forecast_hour hours.

    Args:
        run_date: Model run date as YYYY-MM-DD.
        cycle: Forecast cycle hour (00, 06, 12, 18).
        forecast_hour: Number of hours into the forecast.

    Returns:
        ISO 8601 datetime string in UTC.
    """
    run_dt = datetime.strptime(f"{run_date}T{cycle}:00:00", "%Y-%m-%dT%H:%M:%S").replace(
        tzinfo=timezone.utc,
    )
    valid_dt = run_dt + timedelta(hours=forecast_hour)
    return valid_dt.isoformat()


def generate_date_range(start_date: str, end_date: str | None = None) -> list[str]:
    """Generate a list of date strings from start_date to end_date inclusive.

    Args:
        start_date: Start date as YYYY-MM-DD.
        end_date: End date as YYYY-MM-DD. Defaults to today (UTC).

    Returns:
        List of date strings in YYYY-MM-DD format.
    """
    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date) if end_date else datetime.now(tz=timezone.utc).date()

    dates = []
    current = start
    while current <= end:
        dates.append(current.isoformat())
        current += timedelta(days=1)

    return dates


ALL_ENSEMBLE_MEMBERS = ["c00"] + [f"p{i:02d}" for i in range(1, 31)]
"""All 31 GEFS ensemble members: 1 control (c00) + 30 perturbed (p01-p30)."""
