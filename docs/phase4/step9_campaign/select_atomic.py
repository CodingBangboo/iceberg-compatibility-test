"""Risk-based atomic selection for the Step 9 campaign (offline, deterministic).

One case per distinct harness path: (lane, family, fixture root, status), formats rotated,
multi-binding variants preferred. Usage: select_atomic.py MANIFEST CLIENT SERVER [lane ...]
"""
import json, sys, hashlib, collections
manifest, client, server, cap, *lanes = sys.argv[1:]
cap = int(cap)
lanes = lanes or ["adopted"]
RUN = {"ADMITTED", "ADMITTED_AS_PROBE", "ADMITTED_EXPECTED_NEGATIVE"}
groups = collections.defaultdict(list)
for line in open(manifest):
    r = json.loads(line)
    if r["client"] != client or r["server"] != server or r["lane"] not in lanes:
        continue
    if r["status"] not in RUN or not r.get("case_id"):
        continue
    key = (r["lane"], r["family"], r["inventory_fixture"], r["status"])
    groups[key].append(r)
fmt_cycle = collections.Counter()
out = []
for key in sorted(groups):
    rows = groups[key]
    # prefer variants (bindings_total > 1), then the least-used format so far, then a hash
    rows.sort(key=lambda r: (-(r["bindings_total"] > 1), fmt_cycle[r["initial_format"]],
                             hashlib.sha256(r["case_id"].encode()).hexdigest()))
    pick = rows[0]
    fmt_cycle[pick["initial_format"]] += 1
    out.append(pick)
def risk(r):
    simple = r["inventory_fixture"] in ("base", "namespace")
    return (-(2 * (not simple) + 2 * (r["status"] != "ADMITTED") + (r["bindings_total"] > 1)),
            hashlib.sha256(r["case_id"].encode()).hexdigest())
out.sort(key=risk)
skipped = out[cap:]
out = out[:cap]
for r in out:
    print(r["case_id"], r["lane"], r["family"], r["inventory_fixture"], r["status"],
          f"V{r['initial_format']}", r["operation_id"], json.dumps(r["binding"]), sep="\t")
print(f"# {len(out)} cases selected, {len(skipped)} paths deferred", file=sys.stderr)
with open(sys.argv[0] + f".deferred-{client}-{server}.tsv", "w") as fh:
    for r in skipped: print(r["case_id"], r["family"], r["inventory_fixture"], r["status"], sep="\t", file=fh)
