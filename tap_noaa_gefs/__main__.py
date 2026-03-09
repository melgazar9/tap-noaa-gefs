"""NoaaGefs entry point."""

from __future__ import annotations

from tap_noaa_gefs.tap import TapNoaaGefs

TapNoaaGefs.cli()
