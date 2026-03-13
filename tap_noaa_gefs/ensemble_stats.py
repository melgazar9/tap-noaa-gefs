"""Compute ensemble statistics from GEFS member values."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Sequence

import numpy as np


class EnsembleStatistics:
    """Compute ensemble statistics from an array of member values.

    All statistics are computed using numpy vectorized operations.
    No loops are used for the actual computation.
    """

    SUPPORTED_STATISTICS = frozenset(
        {
            "mean",
            "std",
            "min",
            "max",
            "median",
            "p10",
            "p25",
            "p75",
            "p90",
        }
    )

    @staticmethod
    def compute(member_values: Sequence[float | None], statistics: list[str]) -> dict:
        """Compute requested statistics from ensemble member values.

        Args:
            member_values: Values from each ensemble member (c00, p01-p30).
            statistics: Which stats to compute (e.g. ["mean", "std", "min", "max"]).

        Returns:
            Dict of {stat_name: value} plus n_members count.
        """
        valid = [v for v in member_values if v is not None and not np.isnan(v)]
        arr = np.array(valid, dtype=np.float64)

        if len(arr) == 0:
            null_result: dict[str, float | int | None] = dict.fromkeys(statistics)
            null_result["n_members"] = 0
            return null_result

        stat_functions: dict[str, Any] = {
            "mean": lambda a: float(np.mean(a)),
            "std": lambda a: float(np.std(a, ddof=0)),
            "min": lambda a: float(np.min(a)),
            "max": lambda a: float(np.max(a)),
            "median": lambda a: float(np.median(a)),
        }

        result: dict[str, float | int | None] = {}
        for stat in statistics:
            if stat in stat_functions:
                result[stat] = round(stat_functions[stat](arr), 4)
            elif stat.startswith("p") and stat[1:].isdigit():
                percentile = int(stat[1:])
                result[stat] = round(float(np.percentile(arr, percentile)), 4)

        result["n_members"] = len(arr)
        return result
