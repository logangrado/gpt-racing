#!/usr/bin/env python3
"""Top-level orchestrator.

This is the only module that calls into both `ingestion` and `computation` — every
other module stays within a single phase. Rendering and persistence are wired in by
`cli/core.py` and `persistence.py`, not here.
"""

import functools
from pathlib import Path

from gpt_racing import computation, ingestion
from gpt_racing.computation.elo import ELOMMR
from gpt_racing.config import RatingConfig, append_races_to_config, load_config_dict
from gpt_racing.ingestion.base import IngestionClient
from gpt_racing.ingestion.iracing.league import fetch_new_races


def run_pipeline(config: RatingConfig, client: IngestionClient) -> dict:
    """
    Ingest and compute ratings for a config.
    """
    if not config.races:
        print("No races in config, nothing to compute.")
        return {"race_results": [], "standings": [], "points": [], "ELO": []}

    elo_mmr = ELOMMR(config.elo)

    if config.elo and config.elo.previous_seasons:
        prev_races = functools.reduce(lambda x, y: x + y, [s.races for s in config.elo.previous_seasons])
        prev_ingested = ingestion.ingest_races(prev_races, client)
        elo_mmr = computation.prime_elo_from_previous_seasons(config.elo, prev_ingested, elo_mmr)

    ingested = ingestion.ingest_races(config.races, client)
    result_df, name_df = computation.compute_race_results(ingested)

    return computation.compute_standings(config, result_df, name_df, elo_mmr)


def list_driver_names(config: RatingConfig, client: IngestionClient):
    """Return the (user_id, display_name) DataFrame for all drivers in config.races."""
    ingested = ingestion.ingest_races(config.races, client)
    _, name_df = computation.compute_race_results(ingested)
    return name_df


def sync_league_races(config_path, league_id: int, season_id: int, client: IngestionClient) -> list[dict]:
    """Fetch newly-completed league races not already present in config_path, and append them to it."""
    config_dict = load_config_dict(config_path)
    existing_ids = {r["subsession_id"] for r in config_dict["races"]}
    new_races = fetch_new_races(client, league_id, season_id, existing_ids)
    if new_races:
        append_races_to_config(Path(config_path), new_races)
    return new_races
