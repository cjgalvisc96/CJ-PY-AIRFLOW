# Agent Harness

Work on this repository is done by a small team of role-specialized agents coordinated by a
**Lead** (harness engineering). Each role has a charter in its `role.md` stating its mission,
responsibilities, inputs, outputs and, most importantly, its **boundaries**.

## Layout

Everything an AI coding agent needs to work on this project lives in this folder, whichever
model or tool drives it:

```
.harness/
├── <role>/role.md   # the team: architect, developer, devops, lead, sre, tester
├── rules/           # always-on constraints: airflow, architecture, coding-style, testing
├── skills/          # step-by-step procedures: add-dag-task, add-pipeline
└── commands/        # runnable workflows: quality-gate
```

Tool-specific folders only **link** here. `AGENTS.md` at the project root is the entry point
most tools read; `CLAUDE.md` and `.claude/{commands,rules,skills}` are symlinks into this
folder. To support another tool, add a link — do not copy the content.

## The team

| Role | File | Owns |
|------|------|------|
| **Lead** | [`lead/role.md`](lead/role.md) | Coordination, sequencing, definition of done |
| **Developer** | [`developer/role.md`](developer/role.md) | Pipeline library code and thin DAG files |
| **Architect** | [`architect/role.md`](architect/role.md) | Module boundaries, import-linter contracts, ADRs |
| **Tester** | [`tester/role.md`](tester/role.md) | Test pyramid (unit / DAG / integration / e2e / Whirl), coverage ≥ 97% |
| **DevOps** | [`devops/role.md`](devops/role.md) | Image, docker compose, Whirl env, Helm charts, CI |
| **SRE** | [`sre/role.md`](sre/role.md) | OpenTelemetry, Prometheus, Grafana, Jaeger, alerts, runbooks |

## How to use the roles

1. **Start with the Lead.** The Lead decomposes the request, assigns tasks to roles and sequences
   them (library → DAG → tests → deployment → observability → docs).
2. **Each role stays in its lane.** When a change crosses a boundary (for example a Developer change
   that needs a new import-linter contract) the role hands off to the owner.
3. **The Architect guards the boundaries.** `dags/` orchestrate only; business logic lives in
   `src/airflow_pipelines`; pipelines are independent; `common` is the only shared kernel.
4. **The Tester gates correctness.** No change is done until `task check:all` is green and the
   affected DAGs pass `task whirl:ci DAG=<id>`.
5. **DevOps and SRE own the runtime.** Compose / Whirl / Helm are DevOps; telemetry, dashboards,
   alerts and runbooks are SRE.

## Non-negotiables every role enforces

- **Thin DAGs**: a DAG file wires tasks; every task body is a one-line call into the library.
- **Idempotent tasks**: re-running or backfilling a partition never duplicates or corrupts data.
- **No secrets in code or values**: connections come from `AIRFLOW_CONN_*` env / a secrets backend.
- **Parse-time is cheap**: no network, DB or heavy imports at DAG import time.
- **Same image everywhere**: compose, Whirl and Kubernetes run the same library and DAGs, pinned by
  the official Airflow constraints.
- **Observable by default**: failures are counted, business volumes are measured, spans wrap I/O.
- **SOLID, DRY, KISS, YAGNI**: overengineering is a defect.

The concrete, checkable rules live in [`.harness/rules/`](rules/).

## Rules, skills and commands

- **Rules** are always-on constraints, loaded through the root `CLAUDE.md`. They mirror what
  `import-linter`, ruff, pyright, vulture, pytest and the DAG integrity tests enforce.
- **Skills** are step-by-step procedures for recurring structural tasks.
- **Commands** are runnable workflows; `quality-gate` is what CI runs.

The role-based team is described [above](#the-team). Where this folder and `docs/`
disagree, `docs/` (and its ADRs) win and these files must be updated.
