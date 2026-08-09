#!/usr/bin/env python3

import os
import warnings

import polars as pl
from iracing_oauth_client import Config, IRacingOAuthClient
from iracingdataapi.client import irDataClient

from gpt_racing import CACHE_PATH
from gpt_racing.ingestion.cache import CachingProxy
from gpt_racing.ingestion.iracing.parse import get_qualy_result, get_race_result
from gpt_racing.vault import vault


def _get_iracing_oauth_client():

    config = Config()

    # Create OAuth client
    client = IRacingOAuthClient(
        client_id=os.environ.get("CLIENT_ID") or vault["client_id"],
        client_secret=os.environ.get("CLIENT_SECRET") or vault["client_secret"],
        username=os.environ.get("CLIENT_USERNAME") or vault["username"],
        password=os.environ.get("CLIENT_PASSWORD") or vault["password"],
        request_timeout=config.request_timeout,
        token_refresh_buffer_seconds=config.token_refresh_buffer_seconds,
        log_level=config.log_level,
        log_format=config.log_format,
        ir_env=config.ir_env,
    )

    # Authenticate
    if client.authenticate():
        print("Successfully authenticated!")
        print(f"Token expires at: {client.token_expires_at}")
    else:
        print("Authentication failed!")

    return client


def _get_token() -> str:
    oauth_client = _get_iracing_oauth_client()

    token = str(oauth_client.access_token)

    return token


def _load_client() -> irDataClient:
    """
    Retrieve an IRDataClient.

    Asks for username/password, if not already stored. Password will be stored encrypted.

    Else, loads client using existing username/password
    """

    # use_pydantic=True is the library's desired path but iracingdataapi's own
    # MemberProfileResponse model incorrectly requires logo_url: str when the
    # API can return None — causing ValidationError against real data. Suppress
    # the deprecation until the library fixes its model.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        ir_client = irDataClient(access_token=_get_token())

    return ir_client


class IracingClient:
    def __init__(self, cache=True, cache_path=CACHE_PATH):
        if cache:
            self._client = CachingProxy(
                client_factory=_load_client,
                cache_path=cache_path,
                no_cache=frozenset({"league_season_sessions"}),
            )
        else:
            self._client = _load_client()

        self._cust_id = self._client.member_profile()["cust_id"]

    def get_race_result(self, subsession_id: int) -> pl.DataFrame:
        result = self._client.result(subsession_id)

        # Find the race results
        session_result = result["session_results"]

        race_result = get_race_result(result)

        return race_result

    def get_qualy_result(self, subsession_id: int) -> pl.DataFrame:
        result = self._client.result(subsession_id)

        # Find the race results
        session_result = result["session_results"]

        race_result = get_qualy_result(result)

        return race_result

    def get_lap_data(self, subsession_id: int) -> pl.DataFrame:
        return pl.DataFrame(self._client.result_lap_chart_data(subsession_id))

    def get_league_sessions(self, league_id: int, season_id: int) -> list[dict]:
        """Returns completed sessions (has_results=True) for the given league season.
        Each dict has: subsession_id (int), track_name (str), launch_at (str).
        NOT cached — list grows as races complete.
        """
        result = self._client.league_season_sessions(league_id, season_id)
        sessions = result["sessions"] if isinstance(result, dict) else result.sessions
        return [
            {
                "subsession_id": s["subsession_id"] if isinstance(s, dict) else s.subsession_id,
                "track_name": s["track"]["track_name"] if isinstance(s, dict) else s.track.track_name,
                "launch_at": s["launch_at"] if isinstance(s, dict) else s.launch_at,
            }
            for s in sessions
            if (s.get("has_results") if isinstance(s, dict) else s.has_results)
            and (s.get("subsession_id") if isinstance(s, dict) else s.subsession_id) is not None
        ]

    def search_sessions(self, start_time, end_time, cust_id=None):
        if cust_id is None:
            cust_id = self._cust_id

        # Start_time/end_time must be no more than 90 days apart!

        return pl.DataFrame(
            self._client.result_search_hosted(
                start_range_begin=start_time,
                start_range_end=end_time,
                cust_id=cust_id,
            )
        )
