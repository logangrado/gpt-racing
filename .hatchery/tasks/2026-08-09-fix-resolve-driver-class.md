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

*(To be filled in after planning discussion)*

## Progress Log

*(Steps will appear here once the plan is agreed)*

## Summary

*(Fill in on completion — then remove Agreed Plan and Progress Log above.
Cover: key decisions made, patterns established, files changed, gotchas,
and anything a future agent working in this repo should know.)*
