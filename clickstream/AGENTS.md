# AGENTS.md

Guidelines for coding agents working in this repo. See `README.md` for usage and `Design.md` for the design and decisions.

## Setup
- Use Python **3.12** (PyFlink doesn't support newer versions). Manage everything with `uv`: `uv sync`, `uv run ...`. Don't use bare `pip`.
- Flink needs Java 17: `export JAVA_HOME=/opt/homebrew/opt/openjdk@17`.
- Keep the `[tool.uv.extra-build-dependencies]` pin in `pyproject.toml`. `apache-beam` builds from source and needs `setuptools<81`.

## Layout
- `generator.py`: `clicks-gen`, which writes click events as JSON-lines into a watched folder.
- `job.py`: `clicks-job`, the Flink SQL job (page allowlist filter, 1-min tumbling window, print sink).
- `test_job.py`, `test_generator.py`: the tests.

## Rules
- Run `uv run pytest` before every commit. All tests must pass.
- The job's SQL lives in `source_ddl()` / `agg_query()` so tests can run it in batch mode. Keep it there, and update `test_job.py` when the filter or aggregation changes.
- The generator must publish files atomically: write `_*.tmp`, then rename. Flink skips files that start with `_` or `.`.
- If you change the event schema, update `generator.py`, the DDL in `job.py` and `sql/init.sql`, the test fixture and `Design.md` together.
- Validate CLI inputs at the boundary. Numeric options must be positive and finite.
- Keep changes small. Don't add dependencies, frameworks or abstractions until a need is real. Things deliberately left out (Kafka, checkpointing, sliding windows) are listed in `Design.md`.
- Never commit `data/`, `.venv/` or caches (they're already in `.gitignore`).
- Commit messages follow Conventional Commits (`feat:`, `fix:`, `chore:`, `docs:`).
