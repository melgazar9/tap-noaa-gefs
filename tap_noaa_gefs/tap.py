"""NOAA GEFS ensemble weather forecast tap.

Extracts historical weather ensemble forecast data from the NOAA Global Ensemble
Forecast System (GEFS). GEFS runs 31 ensemble members (1 control + 30 perturbed)
4 times daily, providing probabilistic weather forecasts.

Two output modes:
- "statistics" (default): Emits mean, std, min, max, percentiles per grid point.
- "members": Emits individual member values (31x data volume).
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_noaa_gefs.streams import (
    GEFSEnsembleMembersStream,
    GEFSEnsembleStatisticsStream,
)

if TYPE_CHECKING:
    from singer_sdk import Stream

logger = logging.getLogger(__name__)


class TapNOAAGEFS(Tap):
    """Singer tap for NOAA GEFS ensemble weather forecast data."""

    name = "tap-noaa-gefs"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "source",
            th.StringType,
            default="nomads",
            description=(
                "Data source: 'nomads' (server-side filtered, ~10 day history) "
                "or 'aws_s3' (full files, ~30-60 day rolling window)."
            ),
        ),
        th.Property(
            "nomads_url",
            th.StringType,
            default="https://nomads.ncep.noaa.gov/cgi-bin/filter_gefs_atmos_0p25s.pl",
            description="NOMADS GEFS filter endpoint URL.",
        ),
        th.Property(
            "start_date",
            th.StringType,
            required=True,
            description="First forecast run date to extract (YYYY-MM-DD).",
        ),
        th.Property(
            "end_date",
            th.StringType,
            description="Last forecast run date to extract (YYYY-MM-DD). Defaults to today.",
        ),
        th.Property(
            "cycles",
            th.ArrayType(th.StringType),
            default=["00", "12"],
            description="Which forecast cycles to extract. Options: 00, 06, 12, 18.",
        ),
        th.Property(
            "forecast_hours",
            th.ArrayType(th.IntegerType),
            default=[0, 24, 48, 72, 120, 240],
            description=(
                "Which forecast hours to extract (0-240 for 0.25 degree resolution). "
                "GEFS runs at 3-hour intervals."
            ),
        ),
        th.Property(
            "variables",
            th.ArrayType(th.StringType),
            default=["TMP", "UGRD", "VGRD", "APCP"],
            description=(
                "GRIB2 variable names to extract. "
                "Common: TMP (temperature), UGRD/VGRD (wind), APCP (precipitation)."
            ),
        ),
        th.Property(
            "levels",
            th.ArrayType(th.StringType),
            default=["2 m above ground", "10 m above ground", "surface"],
            description="GRIB2 level descriptions for NOMADS filtering.",
        ),
        th.Property(
            "bounding_box",
            th.ObjectType(
                th.Property("north", th.NumberType),
                th.Property("south", th.NumberType),
                th.Property("east", th.NumberType),
                th.Property("west", th.NumberType),
            ),
            default={"north": 50, "south": 24, "west": -125, "east": -66},
            description="Geographic bounding box. Default: CONUS (24-50N, 125-66W).",
        ),
        th.Property(
            "grid_step",
            th.IntegerType,
            default=4,
            description=(
                "Extract every Nth grid point. 1=full 0.25 degree (~26k points), "
                "4=1 degree (~1600 points). Controls output volume."
            ),
        ),
        th.Property(
            "output_mode",
            th.StringType,
            default="statistics",
            description=(
                "'statistics' (recommended): Aggregate members into mean/std/min/max/percentiles. "
                "'members': Emit individual member values (31x data volume)."
            ),
        ),
        th.Property(
            "members",
            th.ArrayType(th.StringType),
            default=["*"],
            description=(
                "Which ensemble members to download. ['*'] = all 31. "
                "Or explicit: ['c00', 'p01', 'p02']. Only affects 'members' output mode."
            ),
        ),
        th.Property(
            "statistics",
            th.ArrayType(th.StringType),
            default=["mean", "std", "min", "max", "p10", "p90"],
            description=(
                "Which statistics to compute in 'statistics' output mode. "
                "Options: mean, std, min, max, median, p10, p25, p75, p90."
            ),
        ),
        th.Property(
            "max_requests_per_minute",
            th.IntegerType,
            default=10,
            description="Rate limit for NOMADS requests. Be conservative to avoid bans.",
        ),
        th.Property(
            "max_concurrent_downloads",
            th.IntegerType,
            default=4,
            description="Max parallel member downloads per forecast hour.",
        ),
        th.Property(
            "temp_dir",
            th.StringType,
            description="Directory for temporary GRIB2 files. Default: system temp.",
        ),
        th.Property(
            "strict_mode",
            th.BooleanType,
            default=False,
            description="If true, raise on any download/parse error. If false, skip and log.",
        ),
    ).to_dict()

    def discover_streams(self) -> list[Stream]:
        """Return streams based on output_mode config.

        - "statistics" mode: Returns EnsembleStatisticsStream (1 record per grid point).
        - "members" mode: Returns EnsembleMembersStream (31 records per grid point).

        Returns:
            List containing the appropriate stream for the configured output mode.
        """
        output_mode = self.config.get("output_mode", "statistics")

        if output_mode == "members":
            logger.info("Output mode: members (individual ensemble member values).")
            return [GEFSEnsembleMembersStream(self)]

        logger.info("Output mode: statistics (aggregated ensemble statistics).")
        return [GEFSEnsembleStatisticsStream(self)]


if __name__ == "__main__":
    TapNOAAGEFS.cli()
