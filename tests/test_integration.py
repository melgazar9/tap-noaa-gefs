"""Integration tests for tap-noaa-gefs.

Tests tap discovery, configuration validation, stream partitioning,
and the full data pipeline with mocked GRIB downloads.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from singer_sdk.exceptions import ConfigValidationError

from tap_noaa_gefs.tap import TapNOAAGEFS

MINIMAL_CONFIG = {
    "start_date": "2026-03-10",
    "end_date": "2026-03-10",
    "cycles": ["00"],
    "forecast_hours": [0],
    "variables": ["TMP"],
    "levels": ["2 m above ground"],
}

# Simulates GRIBParser output for 3 ensemble members, 2 grid points, 1 variable.
MOCK_MEMBER_DATA = {
    "c00": [
        {
            "latitude": 40.0,
            "longitude": -100.0,
            "variable": "t2m",
            "level": "2 m above ground",
            "value": 270.0,
            "units": "K",
        },
        {
            "latitude": 42.0,
            "longitude": -98.0,
            "variable": "t2m",
            "level": "2 m above ground",
            "value": 265.0,
            "units": "K",
        },
    ],
    "p01": [
        {
            "latitude": 40.0,
            "longitude": -100.0,
            "variable": "t2m",
            "level": "2 m above ground",
            "value": 275.0,
            "units": "K",
        },
        {
            "latitude": 42.0,
            "longitude": -98.0,
            "variable": "t2m",
            "level": "2 m above ground",
            "value": 268.0,
            "units": "K",
        },
    ],
    "p02": [
        {
            "latitude": 40.0,
            "longitude": -100.0,
            "variable": "t2m",
            "level": "2 m above ground",
            "value": 280.0,
            "units": "K",
        },
        {
            "latitude": 42.0,
            "longitude": -98.0,
            "variable": "t2m",
            "level": "2 m above ground",
            "value": 271.0,
            "units": "K",
        },
    ],
}


class TestTapDiscovery:
    def test_statistics_mode_discovers_correct_stream(self):
        tap = TapNOAAGEFS(config=MINIMAL_CONFIG)
        streams = tap.discover_streams()
        assert len(streams) == 1
        assert streams[0].name == "ensemble_statistics"

    def test_members_mode_discovers_correct_stream(self):
        config = {**MINIMAL_CONFIG, "output_mode": "members"}
        tap = TapNOAAGEFS(config=config)
        streams = tap.discover_streams()
        assert len(streams) == 1
        assert streams[0].name == "ensemble_members"

    def test_statistics_catalog_schema(self):
        tap = TapNOAAGEFS(config=MINIMAL_CONFIG)
        catalog = tap.catalog_dict
        props = set(catalog["streams"][0]["schema"]["properties"])
        expected = {
            "run_date",
            "cycle",
            "forecast_hour",
            "valid_time",
            "latitude",
            "longitude",
            "variable",
            "level",
            "units",
            "mean",
            "std",
            "min",
            "max",
            "median",
            "p10",
            "p25",
            "p75",
            "p90",
            "n_members",
        }
        assert props == expected

    def test_members_catalog_schema(self):
        config = {**MINIMAL_CONFIG, "output_mode": "members"}
        tap = TapNOAAGEFS(config=config)
        catalog = tap.catalog_dict
        props = set(catalog["streams"][0]["schema"]["properties"])
        expected = {
            "run_date",
            "cycle",
            "forecast_hour",
            "valid_time",
            "latitude",
            "longitude",
            "variable",
            "level",
            "member",
            "value",
            "units",
        }
        assert props == expected

    def test_statistics_primary_keys(self):
        tap = TapNOAAGEFS(config=MINIMAL_CONFIG)
        stream = tap.discover_streams()[0]
        assert set(stream.primary_keys) == {
            "run_date",
            "cycle",
            "forecast_hour",
            "latitude",
            "longitude",
            "variable",
        }

    def test_members_primary_keys(self):
        config = {**MINIMAL_CONFIG, "output_mode": "members"}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        assert set(stream.primary_keys) == {
            "run_date",
            "cycle",
            "forecast_hour",
            "latitude",
            "longitude",
            "variable",
            "member",
        }

    def test_both_streams_use_incremental_replication(self):
        for mode in ("statistics", "members"):
            config = {**MINIMAL_CONFIG, "output_mode": mode}
            tap = TapNOAAGEFS(config=config)
            stream = tap.discover_streams()[0]
            assert stream.replication_key == "run_date"


class TestTapConfig:
    def test_missing_start_date_raises(self):
        config = {k: v for k, v in MINIMAL_CONFIG.items() if k != "start_date"}
        with pytest.raises(ConfigValidationError, match="validation failed"):
            TapNOAAGEFS(config=config)

    def test_default_config_values(self):
        tap = TapNOAAGEFS(config={"start_date": "2026-03-10"})
        assert tap.config["source"] == "nomads"
        assert tap.config["output_mode"] == "statistics"
        assert tap.config["grid_step"] == 4
        assert tap.config["max_requests_per_minute"] == 10
        assert tap.config["max_concurrent_downloads"] == 4
        assert tap.config["strict_mode"] is False
        assert tap.config["cycles"] == ["00", "12"]
        assert tap.config["forecast_hours"] == [0, 24, 48, 72, 120, 240]

    def test_custom_config_overrides_defaults(self):
        config = {
            **MINIMAL_CONFIG,
            "source": "aws_s3",
            "grid_step": 1,
            "strict_mode": True,
        }
        tap = TapNOAAGEFS(config=config)
        assert tap.config["source"] == "aws_s3"
        assert tap.config["grid_step"] == 1
        assert tap.config["strict_mode"] is True

    def test_wildcard_members_resolves_to_all(self):
        tap = TapNOAAGEFS(config=MINIMAL_CONFIG)
        stream = tap.discover_streams()[0]
        members = stream._get_active_members()
        assert len(members) == 31
        assert members[0] == "c00"

    def test_explicit_members_list(self):
        config = {**MINIMAL_CONFIG, "members": ["c00", "p01"]}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        assert stream._get_active_members() == ["c00", "p01"]


class TestStreamPartitions:
    def test_single_day_single_cycle(self):
        tap = TapNOAAGEFS(config=MINIMAL_CONFIG)
        stream = tap.discover_streams()[0]
        assert stream.partitions == [{"run_date": "2026-03-10", "cycle": "00"}]

    def test_multi_day_multi_cycle(self):
        config = {**MINIMAL_CONFIG, "end_date": "2026-03-11", "cycles": ["00", "12"]}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        expected = [
            {"run_date": "2026-03-10", "cycle": "00"},
            {"run_date": "2026-03-10", "cycle": "12"},
            {"run_date": "2026-03-11", "cycle": "00"},
            {"run_date": "2026-03-11", "cycle": "12"},
        ]
        assert stream.partitions == expected

    def test_members_stream_same_partitions(self):
        config = {**MINIMAL_CONFIG, "output_mode": "members"}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        assert stream.partitions == [{"run_date": "2026-03-10", "cycle": "00"}]


_MOCK_DOWNLOADS_PATCH = patch(
    "tap_noaa_gefs.client.GEFSBaseStream._download_all_members_for_forecast_hour",
    return_value=MOCK_MEMBER_DATA,
)


@pytest.mark.usefixtures("_mock_downloads")
class TestStatisticsPipeline:
    @pytest.fixture
    def _mock_downloads(self):
        with _MOCK_DOWNLOADS_PATCH:
            yield

    def test_emits_one_record_per_grid_point(self):
        config = {**MINIMAL_CONFIG, "members": ["c00", "p01", "p02"]}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))
        # 2 grid points x 1 variable = 2 records
        assert len(records) == 2

    def test_statistics_values_correct(self):
        config = {
            **MINIMAL_CONFIG,
            "members": ["c00", "p01", "p02"],
            "statistics": ["mean", "min", "max"],
        }
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))

        # Grid point (40.0, -100.0): values 270, 275, 280
        rec = next(r for r in records if r["latitude"] == 40.0)
        assert rec["mean"] == 275.0
        assert rec["min"] == 270.0
        assert rec["max"] == 280.0
        assert rec["n_members"] == 3

        # Grid point (42.0, -98.0): values 265, 268, 271
        rec = next(r for r in records if r["latitude"] == 42.0)
        assert rec["mean"] == 268.0
        assert rec["min"] == 265.0
        assert rec["max"] == 271.0

    def test_record_metadata(self):
        config = {**MINIMAL_CONFIG, "members": ["c00", "p01", "p02"]}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))

        rec = records[0]
        assert rec["run_date"] == "2026-03-10"
        assert rec["cycle"] == "00"
        assert rec["forecast_hour"] == 0
        assert rec["valid_time"] == "2026-03-10T00:00:00+00:00"
        assert rec["variable"] == "t2m"
        assert rec["level"] == "2 m above ground"
        assert rec["units"] == "K"

    def test_no_data_skips_forecast_hour(self):
        with patch(
            "tap_noaa_gefs.client.GEFSBaseStream._download_all_members_for_forecast_hour",
            return_value={},
        ):
            tap = TapNOAAGEFS(config=MINIMAL_CONFIG)
            stream = tap.discover_streams()[0]
            records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))
            assert records == []

    def test_multiple_forecast_hours(self):
        config = {
            **MINIMAL_CONFIG,
            "forecast_hours": [0, 24],
            "members": ["c00", "p01", "p02"],
        }
        with patch(
            "tap_noaa_gefs.client.GEFSBaseStream._download_all_members_for_forecast_hour",
            return_value=MOCK_MEMBER_DATA,
        ):
            tap = TapNOAAGEFS(config=config)
            stream = tap.discover_streams()[0]
            records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))
            # 2 forecast hours x 2 grid points = 4 records
            assert len(records) == 4
            forecast_hours = {r["forecast_hour"] for r in records}
            assert forecast_hours == {0, 24}


@pytest.mark.usefixtures("_mock_downloads")
class TestMembersPipeline:
    @pytest.fixture
    def _mock_downloads(self):
        with _MOCK_DOWNLOADS_PATCH:
            yield

    def test_emits_one_record_per_member_per_grid_point(self):
        config = {**MINIMAL_CONFIG, "output_mode": "members", "members": ["c00", "p01", "p02"]}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))
        # 3 members x 2 grid points = 6 records
        assert len(records) == 6

    def test_all_members_represented(self):
        config = {**MINIMAL_CONFIG, "output_mode": "members", "members": ["c00", "p01", "p02"]}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))
        members_seen = {r["member"] for r in records}
        assert members_seen == {"c00", "p01", "p02"}

    def test_member_records_have_correct_fields(self):
        config = {**MINIMAL_CONFIG, "output_mode": "members", "members": ["c00", "p01", "p02"]}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))

        for record in records:
            assert "member" in record
            assert "value" in record
            assert record["run_date"] == "2026-03-10"
            assert record["cycle"] == "00"
            assert record["forecast_hour"] == 0
            assert record["valid_time"] == "2026-03-10T00:00:00+00:00"
            assert record["member"] in {"c00", "p01", "p02"}
            assert isinstance(record["value"], float)

    def test_member_values_match_input(self):
        config = {**MINIMAL_CONFIG, "output_mode": "members", "members": ["c00", "p01", "p02"]}
        tap = TapNOAAGEFS(config=config)
        stream = tap.discover_streams()[0]
        records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))

        # c00 at (40, -100) should be 270.0
        c00_rec = next(r for r in records if r["member"] == "c00" and r["latitude"] == 40.0)
        assert c00_rec["value"] == 270.0

        # p02 at (42, -98) should be 271.0
        p02_rec = next(r for r in records if r["member"] == "p02" and r["latitude"] == 42.0)
        assert p02_rec["value"] == 271.0

    def test_no_data_skips_forecast_hour(self):
        with patch(
            "tap_noaa_gefs.client.GEFSBaseStream._download_all_members_for_forecast_hour",
            return_value={},
        ):
            config = {**MINIMAL_CONFIG, "output_mode": "members"}
            tap = TapNOAAGEFS(config=config)
            stream = tap.discover_streams()[0]
            records = list(stream.get_records({"run_date": "2026-03-10", "cycle": "00"}))
            assert records == []
