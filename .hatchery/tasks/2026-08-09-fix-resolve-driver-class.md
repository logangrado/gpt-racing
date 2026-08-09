# Task: fix-resolve-driver-class

**Status**: complete
**Branch**: hatchery/fix-resolve-driver-class
**Created**: 2026-08-09 11:53

## Objective

gpt-racing currently fails when a class roster includes drivers who did not appear in the loaded race data.

  Failure path: gpt_racing/classes.py::resolve_driver_classes() iterates every configured driver_class.drivers entry and exact-matches
  entry.name against name_df.display_name. If a configured driver is absent from the current race data, it raises:

  ValueError: Driver name '...' not found in race data

  This is wrong for season rosters: configs should be allowed to list all season drivers, while any given race may only include a subset.

  Fix: in resolve_driver_classes(), absent configured class entries should be skipped, not treated as an error. Then the existing later
  validation should still catch active race drivers who were not assigned to any class when no default class exists.

  Likely minimal change:

  matched = name_df.filter(pl.col("display_name") == entry.name)
  if matched.is_empty():
      continue

  Also check the comment/schema mismatch: the docstring says DriverEntry can match by user_id, but config.py::DriverEntry currently only has
  name, and resolve_driver_classes() only matches by name.

## Context

`DriverEntry` currently supports `name` only. `resolve_driver_classes()` exact-matches that value against `name_df.display_name`; it does not support `user_id` matching despite the old resolver docstring saying it did.

Class configs are season-level rosters, while `name_df` is race-level data. A configured class entry can therefore be valid for the season even when that driver did not start the currently loaded race.

## Summary

`src/gpt_racing/computation/classes.py` now skips configured class roster entries that are absent from the current race data. This lets season rosters include drivers who did not appear in an individual race.

The existing active-driver validation remains responsible for race participants who do not resolve to any class: if no default class exists, active drivers from `name_df` that were not assigned still raise `ValueError("Drivers not assigned to any class...")`.

The resolver docstring was corrected to describe the current schema and behavior: class entries match by exact `display_name`, absent configured entries are ignored, and default/no-default handling applies only to active race drivers.

`tests/computation/test_classes.py` now covers the skip behavior by configuring a nonexistent driver alongside a default class and asserting all active race drivers receive the default class. The previous no-default test still covers active unassigned drivers raising.

Verification:

- `PYTHONPATH=src /home/hatchery/.venv/bin/python -m pytest tests/computation/test_classes.py` passed: 7 passed.
- `PYTHONPATH=src /home/hatchery/.venv/bin/python -m pytest tests/computation` passed: 30 passed, 3 skipped.
- Full `uv run pytest tests -k "not integration"` could not run in this container because dependency sync/build requires a compiler for native packages (`jsonnet` needs `c++`; `great-tables` dependency `multimark` needs `cc`) and the container user cannot install system packages.
