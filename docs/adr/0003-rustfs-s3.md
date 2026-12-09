# 0003 — RustFS as the local S3

**Status:** Accepted

## Context

The pipelines use S3 (landing, lake, recipes). Locally and in CI we need an S3-compatible server.
MinIO stopped publishing its community container images.

## Decision

Use [RustFS](https://github.com/rustfs/rustfs) (`rustfs/rustfs:1.0.7`, Apache-2.0) in compose, Whirl
and the platform chart. The code only talks to S3 through `S3Hook` with an `endpoint_url` in the
connection extra, so production uses AWS S3 with no code change.

## Consequences

- Same S3 API everywhere; buckets are created by an init container / Helm hook Job.
- If RustFS diverges from S3 semantics we use, the integration tier (`tests/integration`) catches it.
