# Task: empty-configs

**Status**: complete
**Branch**: hatchery/empty-configs
**Created**: 2026-08-09 09:32

## Objective

We need to allow empty scoring configs (like 26-2.jsonnet). The CI will add races as they are run. Currently we get a `ValueError: cannot concat empty list` traceback from `pl.concat(result_dfs)` in `_load_race_data` when `config.races` is empty.

Update the scoring code to:
- allow configs that are empty
- if you try to run on an empty config, it just prints and returns, no error

## Context

New season configs (e.g. `configs/gpt/26-2.jsonnet`) start with `races: []` — CI appends race entries as they're run (see `append_races_to_config` / `update_season_entrypoint` in `src/gpt_racing/cli/core.py`). Running the scoring pipeline (`gpt-scoring run`) against such a config crashed because `_load_race_data` unconditionally called `pl.concat(result_dfs)` over a list built by looping over `race_configs` — with zero races, `result_dfs` was empty and `pl.concat` raises.

`RatingConfig.races: List[Race]` (`src/gpt_racing/config.py`) already accepted `races: []` as a valid value — no pydantic schema change was needed, only the scoring logic itself needed to tolerate the empty case.

## Summary

Fixed by adding two early-return guards in `src/gpt_racing/core.py`:

- `compute_ratings(config, client)`: if `not config.races`, prints `"No races in config, nothing to compute."` and returns `{"race_results": [], "standings": [], "points": [], "ELO": []}` — matching the shape of the dict the function normally builds, so callers like `core_entrypoint` (which iterates the dict to write CSV/HTML output files) keep working unchanged, just writing zero files. This guard sits before `ELOMMR` construction and before `race_points_type_df` is built from a list comprehension over `config.races` — that comprehension would itself produce a schema-less DataFrame for an empty list and fail on a later `.join(..., on="subsession_id")`, so short-circuiting at the very top of the function avoids that second failure mode too.
- `_load_race_data(race_configs, client)`: if `not race_configs`, returns two empty `pl.DataFrame()`s before doing any work. This isn't strictly needed for the `compute_ratings` path (already short-circuited above it), but `list_drivers_entrypoint` (`src/gpt_racing/cli/core.py`) calls `_load_race_data` directly and hit the identical `pl.concat` crash on an empty config — same root cause, same fix.

Added `TestEmptyConfig::test_compute_ratings_with_no_races` to `tests/test_core.py`, asserting `compute_ratings` returns the empty-but-well-formed output dict for a `races: []` config, without needing any data registered on `fake_client`.

No changes were needed to `src/gpt_racing/config.py` — an explicit `races: []` was already valid under the existing `List[Race]` field.

Full test suite (`uv run pytest tests/ -k "not integration"`) passes: 78 passed, 7 skipped.
