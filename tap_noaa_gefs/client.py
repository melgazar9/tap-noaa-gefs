"""Base stream class for NOAA GEFS ensemble weather data.

Extends Singer SDK's base Stream (NOT RESTStream) because GEFS data comes from
GRIB2 binary file downloads, not REST JSON endpoints. Handles file download with
retry/backoff, rate limiting, parallel ensemble member downloads via ThreadPoolExecutor,
and temporary file management.
"""

from __future__ import annotations

import logging
import tempfile
import time
from abc import ABC
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING, Any, ClassVar

import backoff
import requests
from singer_sdk import Stream

from tap_noaa_gefs.ensemble_stats import EnsembleStatistics
from tap_noaa_gefs.grib_parser import GRIBParser
from tap_noaa_gefs.helpers import (
    ALL_ENSEMBLE_MEMBERS,
    build_nomads_gefs_url,
    build_s3_gefs_url,
    compute_valid_time,
)

if TYPE_CHECKING:
    from collections.abc import Iterable

    from tap_noaa_gefs.tap import TapNOAAGEFS

logger = logging.getLogger(__name__)

# Shared across all stream instances within a tap run
_request_timestamps: deque[float] = deque()
_throttle_lock = Lock()


class GEFSBaseStream(Stream, ABC):
    """Base stream for GEFS data extraction.

    Downloads GRIB2 files from NOMADS or AWS S3, parses them with cfgrib/xarray,
    and yields flat tabular records. Handles rate limiting and parallel downloads.

    This class extends the base Stream (not RESTStream) because the data source
    is binary GRIB2 files, not a JSON REST API. The Singer SDK's Stream class
    only requires implementing get_records() to yield dicts.
    """

    _tap: TapNOAAGEFS

    MIN_ENSEMBLE_MEMBERS_WARNING_THRESHOLD: ClassVar[int] = 25

    @property
    def _grib_parser(self) -> GRIBParser:
        return GRIBParser()

    @property
    def _temp_dir(self) -> str:
        """Return temp directory for GRIB2 file downloads, creating if needed."""
        configured_dir = self.config.get("temp_dir")
        if configured_dir:
            Path(configured_dir).mkdir(parents=True, exist_ok=True)
            return configured_dir
        return tempfile.gettempdir()

    def _throttle(self) -> None:
        """Enforce rate limiting using a sliding window of request timestamps.

        Uses a shared deque across all stream instances to track request times.
        Sleeps if the request rate exceeds max_requests_per_minute.
        """
        max_rpm = self.config.get("max_requests_per_minute", 10)
        window_seconds = 60.0

        with _throttle_lock:
            now = time.monotonic()

            while _request_timestamps and (now - _request_timestamps[0]) > window_seconds:
                _request_timestamps.popleft()

            if len(_request_timestamps) >= max_rpm:
                sleep_time = window_seconds - (now - _request_timestamps[0])
                if sleep_time > 0:
                    logger.info(
                        "Rate limit reached (%d req/min). Sleeping %.1fs.",
                        max_rpm,
                        sleep_time,
                    )
                    time.sleep(sleep_time)
                    now = time.monotonic()
                    while _request_timestamps and (now - _request_timestamps[0]) > window_seconds:
                        _request_timestamps.popleft()

            _request_timestamps.append(time.monotonic())

    @backoff.on_exception(
        backoff.expo,
        (requests.exceptions.RequestException, IOError),
        max_tries=5,
        max_time=300,
        giveup=lambda e: (
            isinstance(e, requests.exceptions.HTTPError)
            and e.response is not None
            and e.response.status_code in (403, 404)
        ),
    )
    def _download_grib_file(self, url: str, dest_path: str) -> str:
        """Download a GRIB2 file from NOMADS or S3 with retry and backoff.

        Uses streaming download to handle large files efficiently.
        Retries on transient network errors. Gives up immediately on 403/404.

        Args:
            url: Full URL to the GRIB2 file.
            dest_path: Local file path to write the downloaded data.

        Returns:
            The dest_path on success.

        Raises:
            requests.exceptions.HTTPError: On non-retriable HTTP errors.
        """
        self._throttle()
        response = requests.get(url, stream=True, timeout=(30, 300))
        response.raise_for_status()

        with Path(dest_path).open("wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)

        return dest_path

    def _build_member_url(
        self,
        run_date: str,
        cycle: str,
        forecast_hour: int,
        member: str,
    ) -> str:
        """Build the download URL for a specific ensemble member file.

        Routes to NOMADS (with server-side filtering) or AWS S3 based on config.

        Args:
            run_date: Model run date as YYYY-MM-DD.
            cycle: Forecast cycle (00, 06, 12, 18).
            forecast_hour: Forecast hour (0-240).
            member: Ensemble member ID (c00, p01-p30).

        Returns:
            Full download URL.
        """
        source = self.config.get("source", "nomads")

        if source == "nomads":
            return build_nomads_gefs_url(
                nomads_base_url=self.config.get(
                    "nomads_url",
                    "https://nomads.ncep.noaa.gov/cgi-bin/filter_gefs_atmos_0p25s.pl",
                ),
                run_date=run_date,
                cycle=cycle,
                forecast_hour=forecast_hour,
                member=member,
                variables=self.config.get("variables", ["TMP"]),
                levels=self.config.get(
                    "levels",
                    ["2 m above ground", "10 m above ground", "surface"],
                ),
                bounding_box=self.config.get("bounding_box"),
            )

        return build_s3_gefs_url(run_date, cycle, forecast_hour, member)

    def _download_and_parse_member(
        self,
        run_date: str,
        cycle: str,
        forecast_hour: int,
        member: str,
    ) -> list[dict[str, Any]]:
        """Download one ensemble member's GRIB2 file, parse it, and clean up.

        Downloads to a temp file, parses with GRIBParser, deletes the temp file
        in a finally block to prevent disk bloat.

        Args:
            run_date: Model run date.
            cycle: Forecast cycle.
            forecast_hour: Forecast hour.
            member: Ensemble member ID.

        Returns:
            List of parsed records from this member's GRIB2 file.
        """
        url = self._build_member_url(run_date, cycle, forecast_hour, member)
        dest = Path(self._temp_dir) / f"gefs_{run_date}_{cycle}_f{forecast_hour:03d}_{member}.grib2"

        try:
            self._download_grib_file(url, str(dest))
            return self._grib_parser.parse_grib_file(
                file_path=str(dest),
                grid_step=self.config.get("grid_step", 4),
            )
        finally:
            dest.unlink(missing_ok=True)

    def _download_all_members_for_forecast_hour(
        self,
        run_date: str,
        cycle: str,
        forecast_hour: int,
        members: list[str],
    ) -> dict[str, list[dict[str, Any]]]:
        """Download and parse GRIB2 files for all ensemble members in parallel.

        Uses ThreadPoolExecutor for concurrent I/O-bound downloads.
        Missing members (404) are logged as warnings and skipped.

        Args:
            run_date: Model run date.
            cycle: Forecast cycle.
            forecast_hour: Forecast hour.
            members: List of member IDs to download.

        Returns:
            Dict mapping member_id to list of parsed records.
        """
        results: dict[str, list[dict[str, Any]]] = {}
        max_workers = self.config.get("max_concurrent_downloads", 4)

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {
                pool.submit(
                    self._download_and_parse_member,
                    run_date,
                    cycle,
                    forecast_hour,
                    member,
                ): member
                for member in members
            }

            for future in as_completed(futures):
                member = futures[future]
                try:
                    results[member] = future.result()
                except requests.exceptions.HTTPError as exc:
                    if exc.response is not None and exc.response.status_code == 404:
                        logger.warning(
                            "GEFS member %s missing for %s/%s/f%03d (404). Skipping.",
                            member,
                            run_date,
                            cycle,
                            forecast_hour,
                        )
                    elif self.config.get("strict_mode", False):
                        raise
                    else:
                        logger.warning(
                            "GEFS member %s failed for %s/%s/f%03d: %s. Skipping.",
                            member,
                            run_date,
                            cycle,
                            forecast_hour,
                            exc,
                        )
                except Exception:
                    if self.config.get("strict_mode", False):
                        raise
                    logger.warning(
                        "GEFS member %s failed for %s/%s/f%03d. Skipping.",
                        member,
                        run_date,
                        cycle,
                        forecast_hour,
                        exc_info=True,
                    )

        n_members = len(results)
        if n_members < self.MIN_ENSEMBLE_MEMBERS_WARNING_THRESHOLD:
            logger.warning(
                "Only %d/%d members available for %s/%s/f%03d. Data quality may be reduced.",
                n_members,
                len(members),
                run_date,
                cycle,
                forecast_hour,
            )

        return results

    def _compute_statistics_from_members(
        self,
        member_data: dict[str, list[dict[str, Any]]],
        run_date: str,
        cycle: str,
        forecast_hour: int,
    ) -> Iterable[dict[str, Any]]:
        """Aggregate ensemble member records into per-grid-point statistics.

        Groups records by (latitude, longitude, variable), collects values across
        all members, and computes ensemble statistics (mean, std, min, max, etc.).

        Args:
            member_data: Dict of member_id to list of parsed records.
            run_date: Model run date.
            cycle: Forecast cycle.
            forecast_hour: Forecast hour.

        Yields:
            One record per (latitude, longitude, variable) with embedded statistics.
        """
        grid_point_values: dict[tuple, list[float]] = {}
        grid_point_meta: dict[tuple, dict[str, str]] = {}

        for records in member_data.values():
            for record in records:
                key = (record["latitude"], record["longitude"], record["variable"])
                grid_point_values.setdefault(key, []).append(record["value"])
                if key not in grid_point_meta:
                    grid_point_meta[key] = {
                        "level": record["level"],
                        "units": record["units"],
                    }

        requested_statistics = self.config.get(
            "statistics",
            ["mean", "std", "min", "max", "p10", "p90"],
        )
        valid_time = compute_valid_time(run_date, cycle, forecast_hour)

        for (lat, lon, variable), values in grid_point_values.items():
            stats = EnsembleStatistics.compute(values, requested_statistics)
            meta = grid_point_meta[(lat, lon, variable)]

            yield {
                "run_date": run_date,
                "cycle": cycle,
                "forecast_hour": forecast_hour,
                "valid_time": valid_time,
                "latitude": lat,
                "longitude": lon,
                "variable": variable,
                "level": meta["level"],
                "units": meta["units"],
                **stats,
            }

    def _yield_individual_members(
        self,
        member_data: dict[str, list[dict[str, Any]]],
        run_date: str,
        cycle: str,
        forecast_hour: int,
    ) -> Iterable[dict[str, Any]]:
        """Yield one record per (member, latitude, longitude, variable).

        Used in "members" output mode where individual member values are preserved
        rather than aggregated into statistics.

        Args:
            member_data: Dict of member_id to list of parsed records.
            run_date: Model run date.
            cycle: Forecast cycle.
            forecast_hour: Forecast hour.

        Yields:
            One record per member per grid point per variable.
        """
        valid_time = compute_valid_time(run_date, cycle, forecast_hour)

        for member_id, records in member_data.items():
            for record in records:
                yield {
                    "run_date": run_date,
                    "cycle": cycle,
                    "forecast_hour": forecast_hour,
                    "valid_time": valid_time,
                    "latitude": record["latitude"],
                    "longitude": record["longitude"],
                    "variable": record["variable"],
                    "level": record["level"],
                    "member": member_id,
                    "value": record["value"],
                    "units": record["units"],
                }

    def _get_active_members(self) -> list[str]:
        """Return the list of ensemble members to download based on config.

        Config "members" can be:
        - ["*"] (default): All 31 members (c00 + p01-p30)
        - Explicit list: ["c00", "p01", "p02"]

        Returns:
            List of member ID strings.
        """
        configured_members = self.config.get("members", ["*"])
        if configured_members == ["*"] or "*" in configured_members:
            return list(ALL_ENSEMBLE_MEMBERS)
        return configured_members
