#!/usr/bin/env python3

from gpt_racing.config import Race
from gpt_racing.ingestion.base import IngestionClient
from gpt_racing.ingestion.models import IngestedRace


def ingest_races(races: list[Race], client: IngestionClient) -> list[IngestedRace]:
    """Fetch raw race/qualy/lap data for each race. Pure ingestion — no computation."""
    ingested = []
    for race_config in races:
        race_result_df = client.get_race_result(race_config.subsession_id)
        qualy_df = client.get_qualy_result(race_config.subsession_id)
        lap_df = client.get_lap_data(race_config.subsession_id)
        ingested.append(
            IngestedRace(
                race_config=race_config,
                race_result_df=race_result_df,
                qualy_df=qualy_df,
                lap_df=lap_df,
            )
        )
    return ingested
