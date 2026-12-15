# v0.6 deck-to-package reconciliation

**Authority:** the unchanged 22-slide deck in `deck/iceberg_compatibility_framework_plan_v0.6.pptx` (PDF companion included). The research package translates its requirements into implementation contracts. The deck is the scope source of truth; this audit does not change the deck, approved missions, or release/format coverage. The package remains v0.6.

## Disagreements and stale instructions corrected

| Finding | Resolution | Deck slides |
|---|---|---|
| Agent prompt still said extensions were opt-in; implementation handover described them as separately selectable. | All seven classifications are mandatory delivery lanes. Targeted execution is permitted for replay, not final acceptance. Updated coordinator and executor responsibilities. | 3, 16–17, 21 |
| Historical research and handover still used capability-selected release census language and V1–V3-only selection. | Complete stable census ≥1.10.1; capability gates execution, not registration. Pinned V4 builds expand the census. Historical pre-floor sources retained as evidence only. | 7–8, 11 |
| V4 narrative and R04 execution task still emphasized only core server upgrades. | All four binary directions, mixed paths, all workload modes and seven mandatory lanes explicitly required for V4; unavailable paths remain blocked; separate experimental results. | 11–17, 21 |
| Old operation transition metadata omitted explicit client rollback; format template only mentioned server-only upgrades and client interaction. | All 342 operation seeds now explicitly enumerate candidate four-direction and mixed-transition obligations, subject to capability/precondition evidence. Format-evolution template combines with every applicable path and fixed-release workload. JSON and CSV operation metadata synchronized. | 7–8, 12–14 |
| Scenario type mapping called fixed-release scenarios dynamic, and mixed-transition key differed from scope classification. | Preserve scope IDs and map exact deck display names; fixed-release workloads atomic/stateful, binary transitions dynamic; before/after workloads are linked comparison controls. Historical producer/coexistence runs at fixed server and multiple actors, not binary replacement. | 3, 12–13, 16–17 |
| Rollback template bindings described only upgrade-then-rollback loops although matrix included direct reverse edges. | Explicit direct reverse and loop forms; preserve state, guard unsupported transitions, resume suffix. Mixed paths may use either direction; they need not contain every direction in a single case. | 13–14, 17 |
| Planner acceptance example counted only forward server paths; pseudocode hard-coded formats and transition cap. | Full four-direction miniature matrix and exact 384-edge set validation; registry-driven format IDs and reviewed configurable bounds. | 8, 11, 13 |
| Verdict JSON did not explicitly include client/server request-observation rule. | Share request evidence policy from workload contract; client-local rejection cannot establish server support, data-plane N/A must be justified, direct probes supplemental. | 15, 19–20 |
| Package documents treated scope JSON as authority and did not always link the dynamic trace. | Deck first; scope JSON and contract elaborate it. Embed unchanged deck/PDF and record SHA-256; include both trace references and Quickstart-first implementation gate. | 7–10, 14, 18, 21–22 |
| Handover had Markdown only, with data spread through phase folders. | Copy all 23 active JSON/CSV files to `handover/` with phase subdirectories and direct scope copy; index and verify byte equality. Exclude inactive archives. | 18, 20–21 |

## Full-deck crosswalk

| Slides | Scope requirement | Canonical package implementation |
|---|---|---|
| 1–4 | Two missions, seven classifications, only client/server binary axes | `scope.json`, `phase1/version_manifest.json`, `phase2/scenario_type_mapping.json` |
| 5–6 | Operation discovery/decomposition | `phase1/operations.json`, `operations.csv`, `operation_decomposition_example.json`, `RESEARCH.md` |
| 7–8 | Generate all obligations, bounded workloads and transition paths before admission | `phase2/GENERATION_ALGORITHM.md`, `workload_transition_contract.json`, `scenario_templates.json`, `scenario_catalog.json` |
| 9–10 | EX.002 server-only upgrade worked trace, unresolved pins | `phase2/generation_trace_EX002.json`, `example_scenarios.json` |
| 11 | Full stable release × release × format grid; floor ≥1.10.1; real draft V4 | `phase2/release_format_matrix.csv`, `phase1/version_manifest.json`, `format_registry.json`, `phase2/v4_experimental_requirements.json` |
| 12 | Atomic, persistent stateful, dynamic workloads | `phase2/workload_transition_contract.json`, `phase1/fixtures.json` |
| 13 | All four directed binary changes, ordered placements and mixed paths | `phase2/transition_format_matrix.csv`, `scenario_templates.json`, `GENERATION_ALGORITHM.md` |
| 14 | EX.012 same-table mixed four-transition trace | `phase2/generation_trace_EX012_dynamic.json`, `example_scenarios.json` |
| 15 | Actual REST boundary and client-local rejection distinction | `phase2/correctness_verdicts.json`, `workload_transition_contract.json` |
| 16–17 | Mandatory core, extension and interaction lanes | `phase2/scenario_type_mapping.json`, `scenario_templates.json`, `SCENARIO_SPECIFICATION.md` |
| 18 | Simple Docker Compose delivery, Quickstart first | `handover/IMPLEMENTATION_HANDOVER.md`, `AGENT_START_PROMPT.md`, `workload_transition_contract.json` |
| 19–20 | Independent oracles, detailed verdicts, reproducible evidence | `phase2/correctness_verdicts.json`, `traceability.csv`, `SCENARIO_SPECIFICATION.md` |
| 21–22 | Phase gates and upstream provenance | `RESEARCH_GAPS.md`, `handover/IMPLEMENTATION_HANDOVER.md`, `phase1/DESIGN_REFERENCES.md`, `design_references.json`, `sources.json` |

## Verification and limits

- Structural validator checks the actual PPTX XML and SHA-256, exact seven-row classification mapping, complete 64-cell stable configuration/format set, full directed 384-edge/format set (96 per direction), mandatory lane metadata, request-evidence policy, stable IDs, references and the complete handover mirror inventory.
- The deck itself is unchanged. 342 operation seeds, 37 fixtures, 17 templates, 44 interactions, 1,412 unbound scenario seeds, and 11 illustrative examples remain. New planner expansions are not materialized runtime results.
- The provisional six-operation/four-transition bounds are configurable pending review, not an exclusion of required coverage. Historical evidence below the release floor and `deferred/` archival records are deliberately retained but not admitted to active runtime axes.
- This is a reconciliation and structural audit, not a fresh exhaustive source audit or runtime compatibility test. Artifact pins, actual capability evidence (especially V4), concrete parameters, full generated workload enumeration, and runtime execution remain open. No unrun test or missing capability counts as passed.
