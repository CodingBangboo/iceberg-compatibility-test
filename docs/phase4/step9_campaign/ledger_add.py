"""Append/replace Step 9 entries in spec/reconciliation/correction_ledger.json from
campaign/ledger_s9.json (list of entries). Idempotent by id."""
import json, pathlib, sys
repo = pathlib.Path(sys.argv[1])
path = repo / "spec/reconciliation/correction_ledger.json"
d = json.loads(path.read_text())
new = json.loads(pathlib.Path(__file__).with_name("ledger_s9.json").read_text())
ids = {e["id"] for e in new}
d["entries"] = [e for e in d["entries"] if e["id"] not in ids] + new
path.write_text(json.dumps(d, indent=2, ensure_ascii=False) + "\n")
print("entries", len(d["entries"]), "added/updated", sorted(ids))
