# Task: better-architecture

**Status**: done
**Branch**: hatchery/better-architecture
**Created**: 2026-08-09 09:49

## Objective

This repo is for computing league scoring from iracing.

It has 3 main functions:

1. Ingestion - Download race results from _iracing_ API
2. Computation - Compute scoring
3. Rendering - Render results as HTML 

Right now, these are conflated in several places.

I would like to create a significantly simplified architecture where each piece is isolated in code, and easily seen as distinct phases.

Please evaluate the repo, and determine:

1. Are there other phases to consider?
2.

## Summary

Split the repo into 4 isolated phase packages plus a thin top-level orchestrator:

- `ingestion/` — raw fetch only, no computation. `IngestionClient` (Protocol),
  `IngestedRace` (dataclass), `ingest_races(races, client)`. `iracing/` is a
  submodule underneath (`client.py`, `parse.py`, `league.py`), so adding another
  backend later means adding a sibling package, not touching this contract.
  Backend-specific caching is now generic: `ingestion/cache.py`'s
  `CachingProxy(client_factory, cache_path, no_cache)` replaced the old
  backend-only `CachedIRClient`.
- `computation/` — pure functions over already-ingested data + config, no client
  reference anywhere: `results.py`, `penalties.py`, `classes.py`, `elo.py`,
  `points.py`, `pipeline.py` (`compute_race_results`,
  `prime_elo_from_previous_seasons`, `compute_standings`).
- `rendering/` — `dispatch.py` (was `output.py`) + `tables.py` (was
  `render_tables.py`), logic unchanged.
- `config/` — `schema.py` (pydantic models, was `config.py`) + `loader.py`
  (jsonnet loading + `append_races_to_config`, moved out of `cli/core.py`).
- Top-level `pipeline.py` — the only module that calls both `ingestion.*` and
  `computation.*`: `run_pipeline`, `list_driver_names`, `sync_league_races`.
- Top-level `persistence.py` — CSV/HTML writing, split into
  `prepare_output_dir` (sentinel/overwrite check) and `write_pipeline_outputs`
  (actual writing) so the original ordering — abort before running computation
  if the output dir is unwritable — is preserved even though the check and the
  write are no longer adjacent lines in one function.
- `cli/core.py` — thin click glue only: load config/client, call pipeline, call
  persistence. Zero business logic.

Key conflation fixed: `core._load_race_data` used to fuse fetching (ingestion)
with renaming/rescaling/lap-inference/penalty-resolution/`compute_results`
(computation) in one per-race loop. That's now `ingestion.ingest_races` (fetch
+ shape into `IngestedRace`) followed by `computation.compute_race_results`
(everything else), called separately from `pipeline.py`.

Tests were reorganized to mirror `src/gpt_racing/`: `tests/computation/`,
`tests/ingestion/iracing/`, `tests/rendering/`, `tests/config/`, plus
`tests/test_pipeline.py` (merged `test_core.py` + `test_integration.py` — every
test in both exercised the full ingest+compute pipeline via a client argument,
so there was no real "pure computation only" subset to split out).
`tests/test_config.py` turned out to hold two unrelated suites and was split:
`TestResolvePenalties` → `tests/computation/test_penalties.py`,
`TestPenaltyValidation` → `tests/config/test_schema.py`. Golden-file HTML refs
for the moved `test_render_tables.py` → `tests/rendering/test_tables.py` live
at `tests/data/ref/tests/rendering/test_tables.py/*.html` now — note the ref
base path in that test file is `Path(__file__).parent.parent / "data" / "ref"`
(one level up from `tests/rendering/`) to keep sharing the single top-level
`tests/data/ref/` tree rather than forking a new one under `tests/rendering/`.
`tests/test_real_integration.py` was deliberately left at the top level
unmoved, to avoid churning its large golden-file tree for no benefit.

Verified: full `pytest` suite passes (81 passed, 11 skipped — the skips are
`@pytest.mark.integration` tests that need real iRacing credentials, same as
before the refactor); `ruff check` reports the same pre-existing lint findings
as before this change (verified by diffing against a clean checkout of HEAD),
plus a few fixed as a side effect (unused imports in the files that got
rewritten rather than moved verbatim); manual smoke test of `core_entrypoint`
and `list_driver_names` against a `FakeClient` produces the expected
`csv/`+`pdf/` output tree; all three `gpt-scoring` CLI subcommands (`run`,
`list-drivers`, `update-season`) still wire up and show correct `--help`.

This was a pure refactor — no scoring or rendering logic changed. Explicit
non-goals (still true, not attempted here): no typed models for computed
results (still DataFrames with documented columns); `compute_standings`'s
rendering-shaped column output still isn't decoupled from `rendering.tables`'s
expectations (that'd be a separate, larger redesign).
