# Claude Code Harness

Configures Claude Code for ongoing AI-assisted development of the Airflow pipelines: the hard rules,
reusable skills and runnable commands, so an agent can contribute without re-deriving the design.

```
.claude/
├── rules/
│   ├── architecture.md   # thin DAGs, independent pipelines, adapters, assets
│   ├── airflow.md        # Airflow 3 idioms: idempotency, partitions, parse-time, TaskFlow pitfalls
│   ├── coding-style.md   # ruff/pyright/vulture, SOLID/DRY/KISS/YAGNI
│   └── testing.md        # pyramid, fakes, coverage >= 97%, Whirl CI
├── skills/
│   ├── add-pipeline/SKILL.md   # new pipeline: library package + DAG + tests + Whirl + docs
│   └── add-dag-task/SKILL.md   # new step in an existing pipeline
└── commands/
    └── quality-gate.md   # the pre-merge gate (mirrors CI)
```

- **Rules** are always-on constraints, loaded through the root `CLAUDE.md`. They mirror what
  `import-linter`, ruff, pyright, vulture, pytest and the DAG integrity tests enforce.
- **Skills** are step-by-step procedures for recurring structural tasks.
- **Commands** are runnable workflows; `quality-gate` is what CI runs.

The role-based team lives in [`.agents/`](../.agents/README.md). Where this directory and `docs/`
disagree, `docs/` (and its ADRs) win and these files must be updated.
