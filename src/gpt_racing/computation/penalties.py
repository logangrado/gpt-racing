#!/usr/bin/env python3

import polars as pl

from gpt_racing.config import Penalty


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
