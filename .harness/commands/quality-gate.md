# Command: quality-gate

Run the full pre-merge gate. It mirrors CI and must pass before any change is merged.

```bash
task check:all            # ruff, pyright, vulture, coverage >= 97%, import-linter, helm render
task test:integration     # real Postgres / RustFS / Weaviate containers
task whirl:ci DAG=<id>    # for every DAG touched by the change
```

| Step | Checks |
|------|--------|
| `check:linter` | ruff lint + format (line length 100) |
| `check:types` | pyright, 0 errors |
| `check:deadcode` | vulture, no findings |
| `test:coverage` | unit + DAG + architecture tiers, branch coverage ≥ 97% |
| `check:architecture` | import-linter: layers, pipeline independence, purity, Weaviate adapter |
| `check:helm` | both charts lint/render for dev and prod |

## If it fails

- Lint/type/dead code → fix the code; don't relax the config.
- Contract → it is a real boundary break; restructure. Changing a contract needs an ADR.
- Coverage → add tests; never lower the threshold.
- Whirl → read the task logs whirl prints, reproduce with `task whirl:start`.
