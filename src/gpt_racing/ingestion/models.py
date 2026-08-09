#!/usr/bin/env python3

from dataclasses import dataclass

import polars as pl

from gpt_racing.config import Race


@dataclass
class IngestedRace:
    """Raw, unprocessed ingestion output for a single race.

    No renaming, rescaling, or computation has been applied to the DataFrames —
    they are exactly what the ingestion client returned.
    """

    race_config: Race
    race_result_df: pl.DataFrame
    qualy_df: pl.DataFrame
    lap_df: pl.DataFrame
