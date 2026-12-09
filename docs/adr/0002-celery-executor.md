# 0002 — CeleryExecutor + Flower

**Status:** Accepted

## Context

Tasks are short and I/O-bound with fan-out bursts (mapped validation and embedding). We want
horizontal scaling that behaves the same in compose and in Kubernetes, and visibility into the queue.

## Decision

CeleryExecutor with Redis as broker, Postgres result backend, two workers by default and Flower for
monitoring. In Kubernetes the official chart runs the workers; prod scales them with KEDA on
queued + running tasks.

## Consequences

- Low task start latency compared with one pod per task (KubernetesExecutor).
- Redis and Flower are extra components to operate; Flower is scraped by Prometheus and backs the
  `CeleryWorkersDown` / `CeleryQueueBacklog` alerts.
- Workers share an environment, so pipeline dependencies must be compatible (see ADR 0001).
