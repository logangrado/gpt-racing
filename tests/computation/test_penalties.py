#!/usr/bin/env python3

import polars as pl
import pytest

from gpt_racing.computation.penalties import resolve_penalties
from gpt_racing.config import Penalty


class TestResolvePenalties:
    def _make_name_df(self, rows):
        return pl.DataFrame(rows, schema={"user_id": pl.Int64, "display_name": pl.String})

    def test_by_user_id(self):
        name_df = self._make_name_df([{"user_id": 1, "display_name": "Alice"}])
        result = resolve_penalties([Penalty(user_id=1, time=5.0)], name_df)
        assert result["user_id"].to_list() == [1]
        assert result["time"].to_list() == [5.0]

    def test_by_name(self):
        name_df = self._make_name_df([{"user_id": 42, "display_name": "Bob"}])
        result = resolve_penalties([Penalty(name="Bob", time=10.0)], name_df)
        assert result["user_id"].to_list() == [42]
        assert result["time"].to_list() == [10.0]

    def test_mixed(self):
        name_df = self._make_name_df(
            [
                {"user_id": 1, "display_name": "Alice"},
                {"user_id": 2, "display_name": "Bob"},
            ]
        )
        result = resolve_penalties([Penalty(user_id=1, time=5.0), Penalty(name="Bob", time=3.0)], name_df)
        assert result["user_id"].to_list() == [1, 2]
        assert result["time"].to_list() == [5.0, 3.0]

    def test_name_not_found_raises(self):
        name_df = self._make_name_df([{"user_id": 1, "display_name": "Alice"}])
        with pytest.raises(ValueError, match="Nobody") as exc_info:
            resolve_penalties([Penalty(name="Nobody", time=5.0), Penalty(name="Ghost", time=3.0)], name_df)
        assert "Ghost" in str(exc_info.value)
