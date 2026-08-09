#!/usr/bin/env python3

from datetime import datetime

import polars as pl


def get_race_result(result: dict) -> pl.DataFrame:
    """
    Get the race result from a result dict
    """
    for session in result["session_results"][::-1]:
        if session["simsession_type_name"].upper() == "RACE":
            df_all = pl.DataFrame(session["results"])

            # Filter out AIs
            df_all = df_all.filter(pl.col("ai") == False)

            # Select columns we care about
            df = df_all.select(
                [
                    "cust_id",
                    "display_name",
                    "finish_position",
                    "finish_position_in_class",
                    "interval",
                    "average_lap",
                    "laps_complete",
                    "class_interval",
                    "qual_lap_time",
                    "starting_position",
                    "starting_position_in_class",
                    "incidents",
                    "car_class_name",
                    "reason_out",
                ]
            )

            df = df.with_columns(
                pl.lit(result["subsession_id"]).alias("subsession_id"),
                pl.lit(datetime.fromisoformat(result["end_time"])).alias("session_end_time"),
            )
            return df

    return None


def get_qualy_result(result: dict) -> pl.DataFrame:
    """
    Get the race result from a result dict
    """
    for session in result["session_results"][::-1]:
        if "QUALIFY" in session["simsession_type_name"].upper():
            df_all = pl.DataFrame(session["results"])

            # Filter out AIs
            df_all = df_all.filter(pl.col("ai") == False)

            # Select columns we care about
            df = df_all.select(
                [
                    "cust_id",
                    "display_name",
                    "finish_position",
                    "finish_position_in_class",
                    "average_lap",
                    "best_lap_time",
                    "interval",
                    "laps_complete",
                    "class_interval",
                    "qual_lap_time",
                    "incidents",
                    "reason_out",
                ]
            )

            df = df.with_columns(
                pl.lit(result["subsession_id"]).alias("subsession_id"),
                pl.lit(datetime.fromisoformat(result["end_time"])).alias("session_end_time"),
            )
            return df

    raise ValueError("")
