#!/usr/bin/env python3

import functools
from typing import Tuple

import polars as pl

from gpt_racing import utils
from gpt_racing.classes import resolve_driver_classes
from gpt_racing.config import Penalty
from gpt_racing.elo_mmr import ELOMMR

# from great_tables import GT
from gpt_racing.iracing_data import IracingDataClient
from gpt_racing.results import compute_results, infer_invalid_laps
from gpt_racing.scoring.points import compute_points_score


def resolve_penalties(penalties: list[Penalty], name_df: pl.DataFrame) -> pl.DataFrame:
    """Resolve a list of Penalty config objects to a user_id/time DataFrame.

    Args:
        penalties: Penalty entries from race config. Each has either ``user_id`` or ``name`` set.
        name_df: Qualifying data for the race.
            Columns: user_id (Int64), display_name (String)

    Returns:
        DataFrame with columns: user_id (Int64), time (Float64)

    Raises:
        ValueError: If any name-based penalties cannot be matched. All unresolved names are
            reported together.
    """
    rows = []
    missing = []
    for p in penalties:
        if p.user_id is not None:
            rows.append({"user_id": p.user_id, "time": p.time})
        else:
            matched = name_df.filter(pl.col("display_name") == p.name)
            if matched.is_empty():
                missing.append(p.name)
            else:
                for user_id in matched["user_id"].to_list():
                    rows.append({"user_id": user_id, "time": p.time})
    if missing:
        raise ValueError(
            f"Penalty driver name(s) not found in race data: {missing}. "
            f"Available names: {name_df['display_name'].to_list()}"
        )
    return pl.DataFrame(rows, schema={"user_id": pl.Int64, "time": pl.Float64})


def _load_race_data(race_configs, client) -> Tuple[pl.DataFrame, pl.DataFrame]:
    if not race_configs:
        return pl.DataFrame(), pl.DataFrame()

    # Load lap data
    result_dfs = []
    name_data = []
    session_metadata = []

    for i, race_config in enumerate(race_configs):
        race_result_df = client.get_race_result(race_config.subsession_id)
        session_metadata += [
            {
                "subsession_id": race_config.subsession_id,
                "session_end_time": race_result_df[0, "session_end_time"],
            }
        ]

        # Load lap time DF
        lap_df = client.get_lap_data(race_config.subsession_id)
        lap_df = lap_df.rename(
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
        qualy_df = client.get_qualy_result(race_config.subsession_id)
        qualy_df = qualy_df.rename(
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
    # session_mdf = session_mdf.with_columns(pl.col("session_end_time").cast(pl.Date).alias("session_end_time"))

    result_df = result_df.join(session_mdf["subsession_id", "session_end_time"], how="left", on="subsession_id")

    return result_df, name_df


def _compute_elo_previous_seasons(elo_config, client, elo_mmr):
    all_races = functools.reduce(lambda x, y: x + y, [x.races for x in elo_config.previous_seasons])

    result_df, name_df = _load_race_data(all_races, client)

    for subsession_id in result_df["subsession_id"].unique():
        this_contest_df = result_df.filter(pl.col("subsession_id") == subsession_id)
        elo_mmr = _compute_elo_from_result_df(this_contest_df, elo_config, elo_mmr, name_df)

    return elo_mmr


def _compute_elo_from_result_df(result_df: pl.DataFrame, elo_config, elo_mmr, name_df):
    contest_df = result_df[["user_id", "finish_position", "subsession_id", "session_end_time"]].rename(
        {"subsession_id": "contest_id", "session_end_time": "contest_date"}
    )

    elo_mmr.update(contest_df, name_df)
    # elo_df, elo_state = compute_elo_mmr(contest_df, elo_config, elo_state)
    # elo_df = pl.DataFrame(elo_df).rename({"contest_id": "subsession_id"})

    # elo_mmr.update(contest_df)

    return elo_mmr


def compute_ratings(config, client):
    """
    Compute ratings given a config
    """
    if not config.races:
        print("No races in config, nothing to compute.")
        return {"race_results": [], "standings": [], "points": [], "ELO": []}

    # players = None
    # past_elo_df = None
    elo_mmr = ELOMMR(config.elo)

    if config.elo and config.elo.previous_seasons:
        elo_mmr = _compute_elo_previous_seasons(config.elo, client, elo_mmr)

    result_df, name_df = _load_race_data(config.races, client)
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
            # .join(points_summary_df.rename({"points": "points_total", "rank": "points_rank"}), on="user_id")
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
