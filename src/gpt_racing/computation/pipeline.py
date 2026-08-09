#!/usr/bin/env python3

from typing import Tuple

import polars as pl

from gpt_racing.computation.classes import resolve_driver_classes
from gpt_racing.computation.elo import ELOMMR
from gpt_racing.computation.penalties import resolve_penalties
from gpt_racing.computation.points import compute_points_score
from gpt_racing.computation.results import compute_results, infer_invalid_laps
from gpt_racing.ingestion.models import IngestedRace


def compute_race_results(ingested_races: list[IngestedRace]) -> Tuple[pl.DataFrame, pl.DataFrame]:
    """Compute per-race results from already-ingested race data. Pure computation —
    no client reference here; ingestion has already happened."""
    if not ingested_races:
        return pl.DataFrame(), pl.DataFrame()

    result_dfs = []
    name_data = []
    session_metadata = []

    for i, ingested in enumerate(ingested_races):
        race_config = ingested.race_config
        race_result_df = ingested.race_result_df

        session_metadata += [
            {
                "subsession_id": race_config.subsession_id,
                "session_end_time": race_result_df[0, "session_end_time"],
            }
        ]

        # Load lap time DF
        lap_df = ingested.lap_df.rename(
            {
                "cust_id": "user_id",
                "lap_number": "lap",
            }
        )

        # For some really stupid reason, the `lap_time` is in 10,000th's of a second, while `interval` is in thousandths
        lap_df = lap_df.with_columns(
            (pl.col("lap_time") / 10000).alias("lap_time"),
            (pl.col("interval") / 1000).alias("interval"),
        )

        # Infer invalid laps
        lap_df = infer_invalid_laps(lap_df)

        # Compute results
        qualy_df = ingested.qualy_df.rename(
            {
                "cust_id": "user_id",
            }
        )

        qualy_df = qualy_df.with_columns((pl.col("best_lap_time") / 10000).alias("best_lap_time"))

        if race_config.penalties:
            penalty_df = resolve_penalties(race_config.penalties, qualy_df.select(["user_id", "display_name"]))
        else:
            penalty_df = None

        result_df = compute_results(lap_df, penalty_df, qualy_df)
        result_df = result_df.with_columns(pl.lit(race_config.subsession_id).alias("subsession_id"))

        race_name = f"race_{i + 1}"
        if race_config.race_name:
            race_name += f"_{race_config.race_name}"
        result_df = result_df.with_columns(pl.lit(race_name).alias("race_name"))

        # Ensure we do not drop out users who qualified, but did not race.
        result_df = result_df.join(
            race_result_df.select(["cust_id", "incidents"]).rename(
                {"cust_id": "user_id", "incidents": "num_incidents"}
            ),
            on="user_id",
            how="left",
        )

        result_dfs.append(result_df)
        name_data.append(qualy_df.select(["user_id", "display_name"]).unique())

    result_df = pl.concat(result_dfs)
    name_df = pl.concat(name_data).unique()

    session_mdf = pl.DataFrame(session_metadata)

    result_df = result_df.join(session_mdf["subsession_id", "session_end_time"], how="left", on="subsession_id")

    return result_df, name_df


def _compute_elo_from_result_df(result_df: pl.DataFrame, elo_config, elo_mmr, name_df):
    contest_df = result_df[["user_id", "finish_position", "subsession_id", "session_end_time"]].rename(
        {"subsession_id": "contest_id", "session_end_time": "contest_date"}
    )

    elo_mmr.update(contest_df, name_df)

    return elo_mmr


def prime_elo_from_previous_seasons(elo_config, ingested_races: list[IngestedRace], elo_mmr: ELOMMR) -> ELOMMR:
    """Fold previously-ingested seasons' races into `elo_mmr` before the current season starts."""
    result_df, name_df = compute_race_results(ingested_races)

    for subsession_id in result_df["subsession_id"].unique():
        this_contest_df = result_df.filter(pl.col("subsession_id") == subsession_id)
        elo_mmr = _compute_elo_from_result_df(this_contest_df, elo_config, elo_mmr, name_df)

    return elo_mmr


def compute_standings(config, result_df: pl.DataFrame, name_df: pl.DataFrame, elo_mmr: ELOMMR) -> dict:
    """
    Compute points/ELO standings from already-computed race results.
    """
    class_df = resolve_driver_classes(config, name_df)
    race_points_type_df = pl.DataFrame(
        [
            {
                "points_type": race.points_type if race.points_type else config.points.default,
                "subsession_id": race.subsession_id,
            }
            for race in config.races
        ]
    )
    contest_df = result_df[
        [
            "user_id",
            "finish_position",
            "subsession_id",
            "session_end_time",
            "fastest_lap_time",
            "num_incidents",
            "laps_complete",
        ]
    ].join(race_points_type_df, on="subsession_id")

    outputs = {
        "race_results": [],
        "standings": [],
        "points": [],
        "ELO": [],
    }
    for subsession_id in contest_df["subsession_id"].unique():
        sub_contest_df = contest_df.filter(pl.col("subsession_id") <= subsession_id)
        this_contest_df = contest_df.filter(pl.col("subsession_id") == subsession_id)

        # POINTS
        points_df = compute_points_score(sub_contest_df, config.points)
        current_points_df = points_df.filter(pl.col("subsession_id") == subsession_id).sort("finish_position")

        # ELO
        elo_mmr = _compute_elo_from_result_df(this_contest_df, config.elo, elo_mmr, name_df)
        elo_df = elo_mmr.collect_results()
        elo_df = elo_df.rename({"contest_id": "subsession_id"})
        current_elo_df = elo_df.filter(pl.col("subsession_id") == subsession_id)

        # JOIN POINTS
        race_result_df = (
            result_df.filter(pl.col("subsession_id") == subsession_id)
            .join(name_df, on="user_id")
            .join(class_df, on="user_id")
            .join(
                points_df[["user_id", "subsession_id", "points", "fastest_lap", "cleanest_driver"]],
                on=["user_id", "subsession_id"],
            )
        )

        # JOIN ELO RATING
        race_result_df = race_result_df.join(
            current_elo_df[["user_id", "subsession_id", "rating", "rating_change", "rank", "rank_change"]],
            on=["user_id", "subsession_id"],
        )

        race_result_df = race_result_df.with_columns(
            pl.col("finish_position").rank("min").over("class_name").cast(pl.Int32).alias("class_position")
        )

        race_result_df = (
            race_result_df.select(
                "display_name",
                "class_name",
                "class_symbol",
                "class_color",
                "start_position",
                "qualify_lap_time",
                "finish_position",
                "class_position",
                "interval",
                "points",
                "rating",
                "rating_change",
                "rank",
                "rank_change",
                "laps_complete",
                "total_time",
                "penalty",
                "average_lap_time",
                "fastest_lap_time",
                "num_incidents",
                "fastest_lap",
                "cleanest_driver",
            )
            .with_columns(pl.col("start_position") + 1, pl.col("finish_position") + 1)
            .sort("finish_position")
        )

        # CREATE SERIES STANDINGs DATAFRAME
        standings_df = (
            points_df.join(result_df.select("subsession_id", "race_name").unique(), on="subsession_id")
            .sort("subsession_id")
            .pivot(on="race_name", index="user_id", values=["points", "drop", "fastest_lap", "cleanest_driver"])
            .join(
                current_points_df["user_id", "cumulative_points", "rank", "rank_change"].rename(
                    {"cumulative_points": "points_total", "rank": "points_rank", "rank_change": "points_rank_change"}
                ),
                on="user_id",
            )
            .join(
                current_elo_df.select("user_id", "rating", "rank", "rank_change", "num_contests").rename(
                    {"rank": "rating_rank", "num_contests": "num_races", "rank_change": "rating_rank_change"}
                ),
                on="user_id",
            )
            .join(name_df, on="user_id")
            .join(class_df, on="user_id")
            .sort(["points_rank", "user_id"])
        )

        standings_df = standings_df.with_columns(
            pl.when(pl.col("points_rank").is_not_null())
            .then(pl.col("points_total").rank("min", descending=True).over("class_name").cast(pl.Int32))
            .otherwise(None)
            .alias("class_rank")
        )

        if outputs["standings"]:
            prev = outputs["standings"][-1].select("user_id", pl.col("class_rank").alias("_prev_class_rank"))
            standings_df = (
                standings_df.join(prev, on="user_id", how="left")
                .with_columns((pl.col("class_rank") - pl.col("_prev_class_rank")).alias("class_rank_change"))
                .drop("_prev_class_rank")
            )
        else:
            standings_df = standings_df.with_columns(pl.lit(None).cast(pl.Int32).alias("class_rank_change"))

        outputs["race_results"].append(race_result_df)
        outputs["standings"].append(standings_df)
        outputs["points"].append(current_points_df)
        outputs["ELO"].append(current_elo_df)

    return outputs
