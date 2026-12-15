# ADR-0001 — Implementation language and runner

- **Status:** accepted
- **Date:** 2026-12-15
- Resolves `scope.json#/proposed_not_approved`: "implementation language; Docker Compose delivery required".

## Context

The handover recommends "Python + pytest or standalone runner" (section 1) and requires
Docker Compose as the final delivery form (section 4, "Delivery"). The deck slide 18 says
the same: "Delivery: Docker Compose, start from official Spark quickstart". Nothing about
the harness language is approved scope; only the Compose delivery is.

## Decision

**Python 3.11+ with pytest, and a zero-runtime-dependency harness.**

- `pyproject.toml` declares `dependencies = []`. Every HTTP call uses `urllib` from the
  standard library; `pytest` is a dev-only extra.
- A `iceberg-compat` console script provides the handover section 5 command surface. Only
  the commands this slice actually implements exist: `validate-spec`, `resolve`,
  `fetch-jars`, `render-env`, `doctor`. `plan`, `run`, `replay` and `report` are absent
  rather than stubbed, so no command can imply coverage that does not exist.
- Exit codes are distinct and machine-readable as section 5 requires: `0` ok,
  `1` validation failure, `2` usage, `3` blocked obligations present.

## Consequences

- The thing we hand to someone else is `docker compose up` plus a README. The Python
  harness orchestrates and attests; it is never a prerequisite for inspecting the stack.
- No dependency resolution step can break a shared run, and there is no supply chain to
  pin beyond Python itself.
- The development host ships Python 3.9.13, which is too old. `uv venv --python 3.11`
  resolves this; `pyproject.toml` enforces `requires-python = ">=3.11"`.
- Deviation from the plan: the plan named `httpx` and `pydantic`. Both were dropped in
  favour of the standard library, because the deliverable is a Compose stack that must
  stay easy for other people to run, and neither earned its weight.
