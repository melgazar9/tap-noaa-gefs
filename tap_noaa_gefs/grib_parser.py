"""GRIB2 file parsing for NOAA GEFS ensemble weather data.

Uses cfgrib and xarray to parse binary GRIB2 files into flat tabular records.
Handles longitude conversion (0-360 to -180/180) and grid step filtering.
"""

from __future__ import annotations

import logging
from typing import Any

import cfgrib
import numpy as np

logger = logging.getLogger(__name__)


class GRIBParser:
    """Parse GRIB2 files and extract weather variables as flat records."""

    def parse_grib_file(
        self,
        file_path: str,
        grid_step: int = 1,
    ) -> list[dict[str, Any]]:
        """Parse a GRIB2 file and return flat records for all variables found.

        NOMADS server-side filtering already limits the file to requested variables,
        levels, and geographic region. We parse ALL variables present in the file
        rather than filtering by name, because GRIB2 ecCodes short names differ
        from NOMADS filter names (e.g. NOMADS "TMP" = ecCodes "t2m").

        cfgrib.open_datasets() returns multiple xarray Datasets (one per level type).
        We iterate all datasets and extract all data variables.

        Args:
            file_path: Path to the GRIB2 file on disk.
            grid_step: Extract every Nth grid point (1=full resolution, 4=quarter).

        Returns:
            List of dicts with keys: latitude, longitude, variable, level, value, units.
        """
        datasets = cfgrib.open_datasets(file_path)  # type: ignore[possibly-missing-attribute,unused-ignore]
        records: list[dict[str, Any]] = []

        for ds in datasets:
            for var_name in ds.data_vars:
                da = ds[var_name]
                records.extend(self._extract_variable_records(da, var_name, grid_step))

        return records

    def _extract_variable_records(
        self,
        data_array: Any,
        var_name: str,
        grid_step: int,
    ) -> list[dict[str, Any]]:
        """Extract records from a single xarray DataArray using vectorized operations.

        Avoids nested Python loops by using xarray's to_dataframe conversion
        and pandas vectorized operations for longitude conversion.

        Args:
            data_array: xarray DataArray for one variable.
            var_name: GRIB2 variable name.
            grid_step: Subsample every Nth grid point.

        Returns:
            List of record dicts.
        """
        level = self._get_level_string(data_array)
        units = data_array.attrs.get("units", "unknown")

        subsampled = data_array.isel(
            latitude=slice(None, None, grid_step),
            longitude=slice(None, None, grid_step),
        )

        df = subsampled.to_dataframe(name="value").reset_index()
        df = df.dropna(subset=["value"])

        if df.empty:
            return []

        # GRIB2 uses 0-360 longitude; convert to -180/180 (vectorized)
        df["longitude"] = np.where(df["longitude"] > 180, df["longitude"] - 360, df["longitude"])
        df["latitude"] = df["latitude"].round(4)
        df["longitude"] = df["longitude"].round(4)
        # GRIB2 stores values as float32; convert to float64 for proper rounding
        df["value"] = df["value"].astype(np.float64).round(4)

        result_df = df[["latitude", "longitude", "value"]].copy()
        result_df["variable"] = var_name
        result_df["level"] = level
        result_df["units"] = units

        return result_df.to_dict("records")

    @staticmethod
    def _get_level_string(data_array: Any) -> str:
        """Extract human-readable level string from xarray DataArray attributes.

        The level height/pressure is stored as a coordinate value matching the
        GRIB_typeOfLevel name (e.g. coordinate "heightAboveGround" = 2.0).
        Falls back to GRIB_name attribute which contains the full description
        (e.g. "2 metre temperature").

        Args:
            data_array: xarray DataArray with GRIB2 metadata.

        Returns:
            Level description string (e.g. "2 m above ground").
        """
        level_type = data_array.attrs.get("GRIB_typeOfLevel", "")

        if level_type == "heightAboveGround":
            height = int(data_array.coords.get(level_type, 0))
            return f"{height} m above ground"

        if level_type == "surface":
            return "surface"

        if level_type == "isobaricInhPa":
            pressure = int(data_array.coords.get(level_type, 0))
            return f"{pressure} mb"

        return level_type or "unknown"
