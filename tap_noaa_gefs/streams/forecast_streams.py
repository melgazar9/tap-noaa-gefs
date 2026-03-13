"""GEFS ensemble forecast data streams.

Two streams based on output_mode config:
- EnsembleStatisticsStream: Aggregates 31 members into per-grid-point statistics.
- EnsembleMembersStream: Emits individual member values (31x data volume).

Both streams are partitioned by (run_date, cycle). Within each partition,
forecast hours are processed sequentially, but member downloads within each
forecast hour are parallelized via ThreadPoolExecutor.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, ClassVar

from singer_sdk import typing as th

from tap_noaa_gefs.client import GEFSBaseStream
from tap_noaa_gefs.helpers import generate_date_range

if TYPE_CHECKING:
    from collections.abc import Iterable

    from singer_sdk.helpers.types import Context

logger = logging.getLogger(__name__)


class GEFSEnsembleStatisticsStream(GEFSBaseStream):
    """GEFS ensemble statistics stream (Approach A - recommended).

    For each (run_date, cycle, forecast_hour, latitude, longitude, variable):
    1. Downloads all 31 ensemble member GRIB2 files in parallel.
    2. Parses each with GRIBParser (cfgrib/xarray).
    3. Computes statistics across members (mean, std, min, max, percentiles).
    4. Emits ONE record with embedded statistics.

    Primary keys: run_date, cycle, forecast_hour, latitude, longitude, variable.
    Replication key: run_date (for incremental sync - don't re-download old runs).
    """

    name = "ensemble_statistics"
    primary_keys: ClassVar[tuple[str, ...]] = (
        "run_date",
        "cycle",
        "forecast_hour",
        "latitude",
        "longitude",
        "variable",
    )
    replication_key = "run_date"
    replication_method = "INCREMENTAL"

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
        th.Property("p25", th.NumberType),
        th.Property("p75", th.NumberType),
        th.Property("p90", th.NumberType),
        th.Property("n_members", th.IntegerType),
    ).to_dict()

    @property
    def partitions(self) -> list[dict[str, str]]:
        """Generate partitions as (run_date, cycle) combinations.

        Date range is determined by start_date config (or state bookmark)
        through end_date config (or today). Cycles are configurable
        (default: ["00", "12"]).

        Returns:
            List of partition dicts with run_date and cycle keys.
        """
        start_date = self.config["start_date"]
        end_date = self.config.get("end_date")
        cycles = self.config.get("cycles", ["00", "12"])

        return [
            {"run_date": run_date, "cycle": cycle}
            for run_date in generate_date_range(start_date, end_date)
            for cycle in cycles
        ]

    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Download all members for each forecast hour, compute and yield statistics.

        For each forecast hour in the configured list:
        1. Download all ensemble member GRIB2 files in parallel.
        2. Compute per-grid-point statistics from member values.
        3. Yield one record per (latitude, longitude, variable).

        Args:
            context: Partition context with run_date and cycle.

        Yields:
            Statistics records for each grid point and variable.
        """
        assert context is not None  # partitions always provide context
        run_date: str = context["run_date"]
        cycle: str = context["cycle"]
        forecast_hours = self.config.get("forecast_hours", [0, 24, 48, 72, 120, 240])
        members = self._get_active_members()

        logger.info(
            "Processing GEFS statistics: %s/%sz, %d forecast hours, %d members.",
            run_date,
            cycle,
            len(forecast_hours),
            len(members),
        )

        for fh in forecast_hours:
            member_data = self._download_all_members_for_forecast_hour(
                run_date,
                cycle,
                fh,
                members,
            )

            if not member_data:
                logger.warning(
                    "No member data available for %s/%s/f%03d. Skipping forecast hour.",
                    run_date,
                    cycle,
                    fh,
                )
                continue

            yield from self._compute_statistics_from_members(
                member_data,
                run_date,
                cycle,
                fh,
            )


class GEFSEnsembleMembersStream(GEFSBaseStream):
    """GEFS individual ensemble members stream (Approach B).

    Emits 31 records per (latitude, longitude, variable) - one per member.
    31x the data volume of statistics mode. Use when downstream needs
    individual member forecasts rather than aggregated statistics.

    Only registered when output_mode config is set to "members".

    Primary keys: run_date, cycle, forecast_hour, latitude, longitude, variable, member.
    Replication key: run_date.
    """

    name = "ensemble_members"
    primary_keys: ClassVar[tuple[str, ...]] = (
        "run_date",
        "cycle",
        "forecast_hour",
        "latitude",
        "longitude",
        "variable",
        "member",
    )
    replication_key = "run_date"
    replication_method = "INCREMENTAL"

    schema = th.PropertiesList(
        th.Property("run_date", th.StringType, required=True),
        th.Property("cycle", th.StringType, required=True),
        th.Property("forecast_hour", th.IntegerType, required=True),
        th.Property("valid_time", th.DateTimeType, required=True),
        th.Property("latitude", th.NumberType, required=True),
        th.Property("longitude", th.NumberType, required=True),
        th.Property("variable", th.StringType, required=True),
        th.Property("level", th.StringType),
        th.Property("member", th.StringType, required=True),
        th.Property("value", th.NumberType),
        th.Property("units", th.StringType),
    ).to_dict()

    @property
    def partitions(self) -> list[dict[str, str]]:
        """Generate partitions as (run_date, cycle) combinations.

        Identical to EnsembleStatisticsStream partitioning.
        """
        start_date = self.config["start_date"]
        end_date = self.config.get("end_date")
        cycles = self.config.get("cycles", ["00", "12"])

        return [
            {"run_date": run_date, "cycle": cycle}
            for run_date in generate_date_range(start_date, end_date)
            for cycle in cycles
        ]

    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Download all members for each forecast hour and yield individual records.

        Args:
            context: Partition context with run_date and cycle.

        Yields:
            One record per member per grid point per variable.
        """
        assert context is not None  # partitions always provide context
        run_date: str = context["run_date"]
        cycle: str = context["cycle"]
        forecast_hours = self.config.get("forecast_hours", [0, 24, 48, 72, 120, 240])
        members = self._get_active_members()

        logger.info(
            "Processing GEFS members: %s/%sz, %d forecast hours, %d members.",
            run_date,
            cycle,
            len(forecast_hours),
            len(members),
        )

        for fh in forecast_hours:
            member_data = self._download_all_members_for_forecast_hour(
                run_date,
                cycle,
                fh,
                members,
            )

            if not member_data:
                logger.warning(
                    "No member data available for %s/%s/f%03d. Skipping forecast hour.",
                    run_date,
                    cycle,
                    fh,
                )
                continue

            yield from self._yield_individual_members(
                member_data,
                run_date,
                cycle,
                fh,
            )
