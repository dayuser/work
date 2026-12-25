# Life OS reliability lab

This is an isolated synthetic Prefect workflow. It does not connect to Notion,
fetch market data, call an AI API, or modify any scheduled task.

## Local acceptance

```sh
uv run --with-requirements requirements.txt python flow.py
```

The top-level `life-os-acceptance` flow passes only if five assertions hold:

- Missing config produces a Failed child flow and zero writes.
- An unavailable readback produces a Failed child flow even if a row was committed.
- Re-running the unverified write recovers the existing row and verifies it.
- Lost acknowledgement after a committed write triggers a task retry and leaves one row.
- Full replay still leaves one row.

The mock sink uses SQLite's primary key and atomic insert; it deliberately does
not claim these guarantees for Notion. A real Notion adapter needs a deterministic
event key, a reliable pre-write lookup, serialized writers per logical key,
verification of fields after write, bounded retries, and explicit failure on
inconclusive lookup. Never recreate after an inconclusive check.

## Cloud deploy (after a user chooses a controlled code repository)

Store these files in a repository, then deploy `flow.py:run_acceptance` with
the official Prefect Cloud CLI. Run manually once; do not configure a recurring
schedule for the synthetic fixture. If using a private repository, authorize
only that repository via the documented GitHub integration. Keep real API keys
in secret storage, never commit them.

```sh
uvx prefect-cloud deploy life-os-reliability/flow.py:run_acceptance --from https://github.com/dayuser/work/tree/master --name life_os_acceptance --with-requirements life-os-reliability/requirements.txt --with-python 3.12
```

The acceptance database is temporary and exists only for one test execution.
The replay test deliberately runs twice within that execution. Cross-execution
durability with a real remote sink is a separate acceptance step.
