#!/usr/bin/env python3

from typing import Protocol

import polars as pl


class IngestionClient(Protocol):
    """Backend-agnostic contract for fetching race data.

    Any ingestion backend (iRacing today, others later) implements this shape.
    Structural typing means test doubles (e.g. `FakeClient`) satisfy it without
    inheriting from anything.
    """

    def get_race_result(self, subsession_id: int) -> pl.DataFrame: ...

    def get_qualy_result(self, subsession_id: int) -> pl.DataFrame: ...

    def get_lap_data(self, subsession_id: int) -> pl.DataFrame: ...

    def get_league_sessions(self, league_id: int, season_id: int) -> list[dict]: ...

    def search_sessions(self, start_time, end_time, cust_id=None) -> pl.DataFrame: ...
