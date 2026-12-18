import json, re, pathlib, collections
R = pathlib.Path("/private/tmp/claude-501/s/600947019917/scratchpad/audit")
ev = json.loads((R/"reports/step9/harness_reliability_audit.json").read_text())
rows = ev["rows"]
md = (R/"HARNESS_RELIABILITY_AUDIT.md").read_text()

def table(counter, h1, h2="results"):
    out = [f"| {h1} | {h2} |", "|---|---:|"]
    out += [f"| {k} | {v} |" for k, v in sorted(counter.items(), key=lambda kv: str(kv[0]))]
    return "\n".join(out)

sxf = collections.Counter(f"{r['suite']} / V{r['initial_format'] if r['initial_format'] is not None else 'N/A'}" for r in rows)
cfg = collections.Counter(f"{r['client']} x {r['server']}" for r in rows)
ver = collections.Counter(r["verdict"] for r in rows)
att = collections.Counter(r.get("attribution","?") for r in rows)
lane = collections.Counter(str(r["lane"]) for r in rows)
runtime = f"""### Executed (actual counts, `reports/step9/harness_reliability_audit.json`)

**{ev['results']} result files** in {len({r['run'] for r in rows})} runs: **{ev['counted_results']} counted**, {ev['controls']} mutation/fault controls, and {ev['results']-ev['counted_results']-ev['controls']} results excluded because a harness defect made them unreliable. Every non-pass result carries an attribution, and the collector refuses to finish if one is missing. Wall clock: 17:57–20:30 local on 2026-12-17 (about 2.5 h of runtime on up to three concurrent stacks, emulated x86_64).

By suite and table format:

{table(sxf, 'suite / initial format')}

By configuration (client x server):

{table(cfg, 'configuration')}

By verdict (all results, controls included):

{table(ver, 'verdict')}

By attribution (instruction 4 categories, plus `attribution_control` and `measured_behaviour`):

{table(att, 'attribution')}

By lane: {', '.join(f'{k} {v}' for k,v in sorted(lane.items()))}. V4 and main results are recorded in the experimental lanes only.

**Attributed non-pass results (counted):**
- **Genuine Iceberg incompatibilities (2), both in the experimental lanes:**
  - S8-F7's server-conformance violation (REST.BAD_REQUEST_IS_400, main client against the 1.12.0 server at V4);
  - S8-F11 reproduced (1.10.1 cannot read 1.12.0's V4 Parquet leaf manifests).
- **Expected unsupported behaviour, unregistered and therefore BLOCKED by rule (5):**
  - TABLE.rename_conflict, TABLE.register_conflict and NS.drop_missing (x2): safe rejections of expected-negative operations with no registry entry;
  - FORMAT.v3_default_read at 1.10.1 ("setting default values in Spark is currently unsupported").
- **Environment or fixture causes, now technically blocked:** RL-0113 (1.10.x streaming checkpoint), RL-0116 (`add_files` staging manifests), RL-0120 (no position-delete file at V3).
- **Harness defects found live:** RL-0099, RL-0119 and RL-0120, each attributed with same-version baselines and the Iceberg source, fixed, and rerun.

**No genuine adopted-format (V1–V3) incompatibility or correctness failure was observed** in this bounded campaign. This is a QA campaign, not an evaluation: that statement is about these {ev['counted_results']} results only."""

paths = ev["implementation_paths"]
groups = collections.defaultdict(list)
for k, v in paths.items():
    groups[k.split(":")[0]].append(f"{k.split(':',1)[1]} ({v})")
ptxt = "\n".join(f"- **{g}**: " + ", ".join(sorted(vs)) for g, vs in sorted(groups.items()))

def one(run, cand):
    for r in rows:
        if r["run"] == run and r["candidate_id"] == cand: return r
replay = one("s9-r2-dynamic-replay", "DY.5a5d37a861d6fb93eb15")
mut = one("s9-r2-dynamic-mutation", "DY.ca6edc16c9ae305569f6")
md = md.replace("RUNTIME_TABLES_PLACEHOLDER", runtime).replace("PATHS_PLACEHOLDER", ptxt)
md = md.replace("REPLAY_PLACEHOLDER", f"{replay['verdict']} at the READ.scan after the attested rollback (reproduced; the first run, INCONCLUSIVE_COMMIT, exposed RL-0119)" if replay else "not run")
md = md.replace("MUTATION_PLACEHOLDER", f"{mut['verdict']} at the transition step, suffix NOT_RUN (detected)" if mut else "not run")
md = md.replace("REPLAY_DETAIL", f"Result: {replay['verdict'] if replay else 'not run'}, at the same step and with the same cause as Step 8 ('Custom types are not yet supported'): the failure is reproducible from the exported plan and frozen artifacts.")
md = md.replace("S8F7_DETAIL", "`s9-r3-atomic-v4` CASE.AT.db48e139f364f8e72f32: FAIL_COMPATIBILITY through REST.BAD_REQUEST_IS_400, with the INSERT reconciled ABORTED per statement")
pathlib.Path(R/"HARNESS_RELIABILITY_AUDIT.md").write_text(md)
print("filled; remaining placeholders:", re.findall(r"[A-Z0-9_]+_PLACEHOLDER|UNIT_PASSED", md))
