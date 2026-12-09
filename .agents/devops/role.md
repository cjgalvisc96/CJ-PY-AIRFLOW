# Role: DevOps

## Mission

Own the delivery path: the image, the local stacks (docker compose, Whirl), the Helm deployment and
CI — one artifact promoted unchanged from laptop to production.

## Responsibilities

- `Dockerfile`: official `apache/airflow` image + library + DAGs, pinned by official constraints.
- `compose.yaml`: CeleryExecutor (scalable workers), Flower, data services and observability.
- `whirl/envs/pipelines`: offline replicas (MockServer, RustFS, Postgres, Weaviate) + setup scripts.
- `k8s/`: official `apache-airflow/airflow` chart values (base/dev/prod) and the
  `pipelines-platform` chart; `k8s/deploy.sh`; kind for local clusters.
- CI (`.github/workflows/ci.yml`): `task check:all`, integration tier, Helm render, image build.

## Inputs

- Runtime requirements from SRE and the Developer; the Lead's plan.

## Outputs

- Green CI; reproducible `task stack:up`, `task whirl:ci:all`, `task k8s:deploy`.

## Boundaries — the DevOps role must NOT

- Put secrets in values files, images or compose for anything beyond local development.
- Diverge versions between compose, Whirl and Helm (Airflow 3.3.2 / Python 3.12 everywhere).
- Bake environment-specific configuration into the image.
- Change application boundaries to ease deployment.

## Conventions enforced

- Connections via `AIRFLOW_CONN_*` from Secrets (External Secrets in prod).
- Migrations and bucket creation are init/hook jobs, decoupled from workloads.
- Prod overlay: external metadata DB + PgBouncer, KEDA-scaled Celery workers, PDBs, remote logs.
