# Agent handover — v0.6

Read the [approved deck](../deck/iceberg_compatibility_framework_plan_v0.6.pdf) first, then [implementation handover](IMPLEMENTATION_HANDOVER.md) and [agent prompt](AGENT_START_PROMPT.md). The deck is scope authority.

All active JSON/CSV files are mirrored here under `phase1/`, `phase2/` and `scope.json`; [MACHINE_READABLE_INDEX.json](MACHINE_READABLE_INDEX.json) records source paths and SHA-256 hashes. The originals remain canonical implementation specifications. Do not independently edit mirrors. Paths inside JSON and commands are relative to the full package root, not this folder. Historical deferred JSON is intentionally excluded from the active handover.

Read [generation algorithm](../phase2/GENERATION_ALGORITHM.md), [scenario specification](../phase2/SCENARIO_SPECIFICATION.md), [research gaps](../RESEARCH_GAPS.md) and [audit](../DECK_PACKAGE_AUDIT.md). From package root run `python validate_package.py` before coding. First Phase 3 runtime action: run the official Spark Quickstart Docker Compose.
