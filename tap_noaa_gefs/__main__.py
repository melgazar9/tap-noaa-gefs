"""NOAA GEFS tap entry point."""

from __future__ import annotations

from tap_noaa_gefs.tap import TapNOAAGEFS

TapNOAAGEFS.cli()
