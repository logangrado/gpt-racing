# Task: fix-resolve-driver-class

**Status**: in-progress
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

## Agreed Plan

1. Update this task file with the agreed plan and a checkbox progress log.
2. Change `resolve_driver_classes()` so configured `DriverEntry.name` values absent from `name_df.display_name` are skipped instead of raising.
3. Update the resolver docstring to match current schema and behavior: `DriverEntry` only supports `name`, absent configured season roster entries are ignored, and active unassigned race drivers still error when no default class exists.
4. Update `tests/computation/test_classes.py`: replace the old `test_name_not_found_raises` expectation with a test proving absent configured drivers are skipped, and keep/adjust assertions that active race drivers without a default still raise.
5. Run the focused class tests, and run the broader test suite if practical.
6. Commit each completed step with a descriptive commit message, ticking the progress log after each step.
7. On completion, convert the task file into the clean ADR format: mark status complete, add final summary, remove Agreed Plan and Progress Log, then commit that final task-file cleanup.

## Progress Log

- [x] 1. Record the agreed plan and progress log in the task file.
- [x] 2. Skip absent configured class roster entries during class resolution.
- [ ] 3. Update resolver documentation to match current schema and behavior.
- [ ] 4. Update class resolver tests for skipped absent roster entries and retained active-driver validation.
- [ ] 5. Run focused and practical broader tests.
- [ ] 6. Finalize the task file as a clean ADR.

## Summary

*(Fill in on completion — then remove Agreed Plan and Progress Log above.
Cover: key decisions made, patterns established, files changed, gotchas,
and anything a future agent working in this repo should know.)*
