"""Emit one line per new result file under the given run dirs: non-PASS verdicts in full,
PASS as a running count; also emit when a runner process exits."""
import json, sys, time, pathlib, subprocess
import glob
dirs = [pathlib.Path(p) for d in sys.argv[1:] for p in (glob.glob(d) or [d])]
seen = set(); passes = {}
while True:
    for d in dirs:
        for f in (sorted(d.rglob("*.json")) if d.exists() else []):
            if f in seen: continue
            seen.add(f)
            try: r = json.loads(f.read_text())
            except Exception: seen.discard(f); continue
            v = r.get("verdict")
            if v is None: continue
            if v.startswith("PASS"):
                passes[d.name] = passes.get(d.name, 0) + 1
                if passes[d.name] % 10 == 0:
                    print(f"{d.name}: {passes[d.name]} passes so far", flush=True)
            else:
                ops = [s.get("label","")[:60] for s in r.get("steps") or [] if not str(s.get("verdict","")).startswith(("PASS","NOT_RUN"))]
                print(f"{d.name}: {v} {r.get('case_id')} {f.name} :: {(r.get('reason') or '')[:150]} :: {ops[:2]}", flush=True)
    n = int(subprocess.run("ps aux | grep -cE '[i]ceberg_compat.cli (atomic|stateful|dynamic)-suite run'", shell=True, capture_output=True, text=True).stdout or 0)
    if n == 0:
        print(f"runners finished; passes={passes}", flush=True); break
    time.sleep(15)
