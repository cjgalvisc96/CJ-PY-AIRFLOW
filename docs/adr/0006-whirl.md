# 0006 — Whirl for offline end-to-end runs

**Status:** Accepted

## Context

Unit and DAG tests prove the code; they do not prove that a DAG runs end to end in a real Airflow
with real storage. Calling the public APIs from CI is flaky and not reproducible.

## Decision

Use [Whirl](https://github.com/godatadriven/whirl) (the approach recommended by the book): a
`pipelines` environment with Postgres, RustFS, Weaviate and MockServer expectations for Open-Meteo and
the FX API. `whirl ci` runs one DAG in a fresh environment and exits with its result;
`task whirl:ci:all` runs every pipeline.

## Consequences

- Deterministic, offline end-to-end runs of each DAG, usable in CI.
- The Whirl environment must be kept in sync with connections (a new connection means a new entry
  in `.whirl.env` and possibly a MockServer expectation) — part of the `add-pipeline` skill.
