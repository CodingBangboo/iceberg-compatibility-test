"""Stateful selection: admitted tests, one per (lane, category/source, root fixture, format)
for the given pair. Usage: select_stateful.py MANIFEST CLIENT SERVER MAX [lane...]"""
import json, sys, hashlib, collections
m, client, server, cap, *lanes = sys.argv[1:]
lanes = lanes or ["adopted"]
g = collections.defaultdict(list)
for l in open(m):
    r = json.loads(l)
    if r["status"] != "ADMITTED" or r["client"] != client or r["server"] != server or r["lane"] not in lanes:
        continue
    g[(r["lane"], r["source"], r["category"], r["root_fixture"], r["initial_format"])].append(r)
out = []
for k in sorted(g, key=str):
    rows = sorted(g[k], key=lambda r: (-len(r["actions"]), hashlib.sha256(r["candidate_id"].encode()).hexdigest()))
    out.append(rows[0])
# longest histories first when capped
out.sort(key=lambda r: -len(r["actions"]))
for r in out[: int(cap)]:
    print(r["candidate_id"], r["lane"], r["source"], r["category"], r["root_fixture"], f"V{r['initial_format']}",
          " -> ".join(a if isinstance(a, str) else a.get("operation_id", str(a)) for a in r["actions"])[:200], sep="\t")
print(f"# {len(out)} groups", file=sys.stderr)
