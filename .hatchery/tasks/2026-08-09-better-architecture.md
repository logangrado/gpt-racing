# Task: better-architecture

**Status**: in-progress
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

## Agreed Plan

*(To be filled in after planning discussion)*

## Progress Log

*(Steps will appear here once the plan is agreed)*

## Summary

*(Fill in on completion — then remove Agreed Plan and Progress Log above.
Cover: key decisions made, patterns established, files changed, gotchas,
and anything a future agent working in this repo should know.)*
