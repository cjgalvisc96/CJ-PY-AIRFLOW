# 0001 — Thin DAGs over a tested library

**Status:** Accepted

## Context

Logic written inside DAG files is hard to unit test, slows parsing, and tends to be duplicated
between DAGs. The book's chapter 14 example uses `DockerOperator` to isolate dependencies, which
adds an image per task and makes local testing slower.

## Decision

- Business logic lives in the installable package `airflow_pipelines` (`src/`); DAG files only wire
  tasks, and each TaskFlow task body is one call into the library.
- The library is installed into the Airflow image with the official constraints, so dependency
  isolation comes from the image instead of one container per task.
- Module boundaries are enforced with `import-linter`.

## Consequences

- 100% branch coverage is reachable with fast, in-process unit and DAG tests.
- Dependency conflicts with Airflow are caught at image build time by the constraints file; a
  pipeline with incompatible dependencies would need `@task.virtualenv`/`@task.docker` or the
  KubernetesPodOperator (not needed today — YAGNI).
