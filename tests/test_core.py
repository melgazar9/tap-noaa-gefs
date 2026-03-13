"""Tests for tap-noaa-gefs.

Basic SDK integration tests and unit tests for core components.
Real production validation should be done via meltano el pipeline runs.
"""

from __future__ import annotations

from tap_noaa_gefs.ensemble_stats import EnsembleStatistics
from tap_noaa_gefs.helpers import (
    ALL_ENSEMBLE_MEMBERS,
    build_nomads_gefs_url,
    build_s3_gefs_url,
    compute_valid_time,
    generate_date_range,
)


class TestEnsembleStatistics:
    """Test ensemble statistics computation."""

    def test_compute_all_statistics(self):
        values = [270.0, 272.0, 274.0, 276.0, 278.0]
        requested = ["mean", "std", "min", "max", "median", "p10", "p90"]
        stats = EnsembleStatistics.compute(values, requested)

        assert stats["mean"] == 274.0
        assert stats["min"] == 270.0
        assert stats["max"] == 278.0
        assert stats["median"] == 274.0
        assert stats["n_members"] == 5

    def test_compute_with_none_values(self):
        values = [270.0, None, 274.0, None, 278.0]
        stats = EnsembleStatistics.compute(values, ["mean", "min", "max"])

        assert stats["mean"] == 274.0
        assert stats["min"] == 270.0
        assert stats["max"] == 278.0
        assert stats["n_members"] == 3

    def test_compute_empty_values(self):
        stats = EnsembleStatistics.compute([], ["mean", "std"])
        assert stats["mean"] is None
        assert stats["std"] is None
        assert stats["n_members"] == 0


class TestHelpers:
    """Test URL builders and utility functions."""

    def test_build_nomads_gefs_url(self):
        url = build_nomads_gefs_url(
            nomads_base_url="https://nomads.ncep.noaa.gov/cgi-bin/filter_gefs_atmos_0p25s.pl",
            run_date="2026-03-10",
            cycle="00",
            forecast_hour=24,
            member="p01",
            variables=["TMP"],
            levels=["2 m above ground"],
            bounding_box={"north": 50, "south": 24, "west": -125, "east": -66},
        )

        assert "filter_gefs_atmos_0p25s.pl" in url
        assert "file=gep01.t00z.pgrb2s.0p25.f024" in url
        assert "dir=%2Fgefs.20260310%2F00%2Fatmos%2Fpgrb2sp25" in url
        assert "var_TMP=on" in url
        assert "lev_2_m_above_ground=on" in url
        assert "subregion=" in url

    def test_build_nomads_gefs_url_control_member(self):
        url = build_nomads_gefs_url(
            nomads_base_url="https://nomads.ncep.noaa.gov/cgi-bin/filter_gefs_atmos_0p25s.pl",
            run_date="2026-03-10",
            cycle="12",
            forecast_hour=0,
            member="c00",
            variables=["TMP", "UGRD"],
            levels=["surface"],
        )

        assert "file=gec00.t12z.pgrb2s.0p25.f000" in url
        assert "var_TMP=on" in url
        assert "var_UGRD=on" in url

    def test_build_s3_gefs_url(self):
        url = build_s3_gefs_url("2026-03-10", "00", 48, "p05")
        assert url == (
            "https://noaa-gefs-pds.s3.amazonaws.com/"
            "gefs.20260310/00/atmos/pgrb2sp25/"
            "gep05.t00z.pgrb2s.0p25.f048"
        )

    def test_compute_valid_time(self):
        vt = compute_valid_time("2026-03-10", "00", 24)
        assert vt == "2026-03-11T00:00:00+00:00"

        vt = compute_valid_time("2026-03-10", "12", 48)
        assert vt == "2026-03-12T12:00:00+00:00"

    def test_generate_date_range(self):
        dates = generate_date_range("2026-03-10", "2026-03-12")
        assert dates == ["2026-03-10", "2026-03-11", "2026-03-12"]

    def test_generate_date_range_single_day(self):
        dates = generate_date_range("2026-03-10", "2026-03-10")
        assert dates == ["2026-03-10"]

    def test_all_ensemble_members(self):
        assert len(ALL_ENSEMBLE_MEMBERS) == 31
        assert ALL_ENSEMBLE_MEMBERS[0] == "c00"
        assert ALL_ENSEMBLE_MEMBERS[1] == "p01"
        assert ALL_ENSEMBLE_MEMBERS[-1] == "p30"
