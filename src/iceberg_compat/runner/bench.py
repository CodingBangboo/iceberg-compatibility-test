"""Phase 4.5 benchmark driver (P01 baseline; reused by later policies).

Runs a saved benchmark selection (`planner.benchmark.select`) case by case through the
*existing* suite runners (`atomic_run`, `stateful_run`, `dynamic_run`): the same
materialisation, executor, verdict classifier, expected-rejection registry and
oracles as every other run. The driver adds only measurement around each case:

* a `timing.Recorder` (exclusive phase times, client calls, fresh JVM starts);
* the server release the case needs (`server_setup`, counted as a swap when the
  running image changes): atomic and stateful runners require the stack to already
  run the record's server; the dynamic runner resets it itself;
* queue wait (time from the run start until the case starts), wall time;
* peak CPU / memory of the project's containers, sampled by `docker stats`.

Per-case metrics are appended to ``metrics.jsonl`` as each case finishes; the
evidence the runners write is untouched (so a differential comparison of evidence is
not polluted by measurement fields).

A benchmark result is an engineering measurement, never a compatibility result.
"""

from __future__ import annotations

import collections
import json
import os
import platform
import shutil
import subprocess
import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from ..adapters import spark
from ..services import compose
from ..services import jars as jars_service
from ..services.state import StackContext
from . import scheduling, timing

POLICY_VERSION = "phase45-policy-1"


@dataclass(frozen=True)
class Policy:
    """An execution policy. Case identity never depends on it."""

    name: str = "isolation-first"
    #: suite order then case id ("canonical"), or the P02 scheduling key ("scheduled")
    order: str = "canonical"
    #: route `spark.run_sql` through `sql_pool` (P04); False = a new JVM per call
    session_pool: bool = False
    #: live pooled applications per worker (each ~550 MB in the Spark container); with
    #: several workers on one Docker VM, fewer keeps memory headroom (Phase 4.5)
    pool_max_apps: int = 3
    workers: int = 1
    version: str = POLICY_VERSION

    def describe(self) -> dict:
        return asdict(self)


BASELINE = Policy()


def canonical_order(cases: list[dict]) -> list[dict]:
    rank = {"atomic": 0, "stateful": 1, "dynamic": 2}
    return sorted(cases, key=lambda c: (rank[c["suite"]], c["case_id"]))


# --------------------------------------------------------------------------- resources

class ResourceSampler:
    """Samples ``docker stats`` for one project's containers in a thread."""

    def __init__(self, project: str, interval_s: float = 5.0):
        self.project = project
        self.interval_s = interval_s
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self.samples = 0
        self._window: dict = {}

    @staticmethod
    def _mem_bytes(text: str) -> float:
        num = text.strip()
        units = {"KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "kB": 1e3, "MB": 1e6,
                 "GB": 1e9, "B": 1}
        for unit, mult in units.items():
            if num.endswith(unit):
                try:
                    return float(num[: -len(unit)]) * mult
                except ValueError:
                    return 0.0
        return 0.0

    def _sample(self) -> None:
        done = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            capture_output=True, text=True, timeout=60)
        if done.returncode != 0:
            return
        cpu_total, mem_total = 0.0, 0.0
        other_cpu, others = 0.0, 0
        per = {}
        for line in done.stdout.splitlines():
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            cpu = float(row.get("CPUPerc", "0%").rstrip("%") or 0)
            if not row.get("Name", "").startswith(self.project + "-"):
                others += 1  # contention: anything else running on the Docker VM
                other_cpu += cpu
                continue
            mem = self._mem_bytes(row.get("MemUsage", "0B").split("/")[0])
            per[row["Name"]] = (cpu, mem)
            cpu_total += cpu
            mem_total += mem
        with self._lock:
            self.samples += 1
            w = self._window
            w["samples"] = w.get("samples", 0) + 1
            w["peak_cpu_pct"] = max(w.get("peak_cpu_pct", 0.0), cpu_total)
            w["peak_mem_bytes"] = max(w.get("peak_mem_bytes", 0.0), mem_total)
            w["cpu_pct_sum"] = w.get("cpu_pct_sum", 0.0) + cpu_total
            w["other_containers_max"] = max(w.get("other_containers_max", 0), others)
            w["other_cpu_pct_max"] = max(w.get("other_cpu_pct_max", 0.0), other_cpu)
            peaks = w.setdefault("peak_mem_by_container", {})
            for name, (_, mem) in per.items():
                peaks[name] = max(peaks.get(name, 0.0), mem)

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._sample()
            except Exception:  # noqa: BLE001 - measurement must never fail a case
                pass
            self._stop.wait(self.interval_s)

    def start(self) -> "ResourceSampler":
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        return self

    def window(self) -> dict:
        """Peaks since the previous call (one case), then reset."""
        with self._lock:
            w, self._window = self._window, {}
        n = w.get("samples", 0)
        return {"samples": n,
                "peak_cpu_pct": round(w.get("peak_cpu_pct", 0.0), 1),
                "mean_cpu_pct": round(w["cpu_pct_sum"] / n, 1) if n else None,
                "peak_mem_mib": round(w.get("peak_mem_bytes", 0.0) / 2 ** 20, 1),
                "other_containers_max": w.get("other_containers_max", 0),
                "other_cpu_pct_max": round(w.get("other_cpu_pct_max", 0.0), 1),
                "peak_mem_mib_by_container": {
                    k: round(v / 2 ** 20, 1)
                    for k, v in sorted((w.get("peak_mem_by_container") or {}).items())}}

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=90)


# --------------------------------------------------------------------------- environment

def _cmd(*args: str, timeout: int = 60) -> str:
    try:
        done = subprocess.run(list(args), capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return f"<error: {exc}>"
    return done.stdout.strip() if done.returncode == 0 else f"<exit {done.returncode}>"


#: RL-0155: the long-running services every case needs. One that is not running (an
#: OOM-killed object store exits 137 and stays down) made every later case grade the
#: outage: 107 BLOCKED_FIXTURE and 7 inconclusive results in 12 minutes on one stack.
STACK_SERVICES = ("object-store", "catalog-db", "rest", "spark")


def stack_down(project: str, run=_cmd) -> list[str]:
    """The stack's services that are not running (empty when all are)."""
    return [f"{project}-{svc}" for svc in STACK_SERVICES
            if run("docker", "inspect", "-f", "{{.State.Running}}", f"{project}-{svc}",
                   timeout=30) != "true"]


def environment(repo: Path, project: str) -> dict:
    """Host, Docker VM, stack and source identity for one benchmark run."""
    docker = {}
    raw = _cmd("docker", "info", "--format", "{{json .}}")
    try:
        info = json.loads(raw)
        docker = {k: info.get(k) for k in (
            "NCPU", "MemTotal", "ServerVersion", "OperatingSystem", "Architecture",
            "KernelVersion", "Driver")}
    except json.JSONDecodeError:
        docker = {"error": raw[:200]}
    env_values = {}
    try:
        for line in compose.env_file(project).read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                k, _, v = line.partition("=")
                if k in ("PLATFORM", "ICEBERG_SERVER_IMAGE", "SPARK_IMAGE",
                         "OBJECT_STORE_IMAGE", "CATALOG_DB_IMAGE", "COMPOSE_PROJECT_NAME",
                         "REST_PORT"):
                    env_values[k] = v
    except (OSError, compose.ComposeError) as exc:
        env_values = {"error": str(exc)}
    host_arch = platform.machine()
    stack_platform = env_values.get("PLATFORM", "")
    native = {"arm64": "linux/arm64", "aarch64": "linux/arm64",
              "x86_64": "linux/amd64", "AMD64": "linux/amd64"}.get(host_arch)
    disk = shutil.disk_usage(repo)
    return {
        "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "host": {"system": platform.system(), "release": platform.release(),
                 "machine": host_arch, "cpu_count": os.cpu_count(),
                 "memory_bytes": _sysctl_mem(),
                 "disk_free_gib": round(disk.free / 2 ** 30, 1),
                 "disk_total_gib": round(disk.total / 2 ** 30, 1),
                 "python": platform.python_version()},
        "docker": docker,
        "docker_compose": _cmd("docker", "compose", "version", "--short"),
        "stack": {"project": project, **env_values,
                  "emulated": bool(stack_platform and native and stack_platform != native),
                  "lane": ("attested (lock platform)" if stack_platform == _lock_platform(repo)
                           else "CONTROL lane (not the lock platform)")},
        "source": {"commit": _cmd("git", "-C", str(repo), "rev-parse", "HEAD"),
                   "dirty": bool(_cmd("git", "-C", str(repo), "status", "--porcelain",
                                      "--untracked-files=no"))},
    }


def _sysctl_mem() -> int | None:
    out = _cmd("sysctl", "-n", "hw.memsize")
    if out.isdigit():
        return int(out)
    try:
        with open("/proc/meminfo") as fh:
            return int(fh.readline().split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None


def _lock_platform(repo: Path) -> str | None:
    try:
        return json.loads((repo / "resolved-lock.json").read_text()).get("platform")
    except (OSError, json.JSONDecodeError):
        return None


def calibrate_jvm_start(container: str, jars_dir: Path, releases: list[str],
                        repeats: int = 3) -> dict:
    """Wall time of a trivial ``spark-sql`` call (``SELECT 1``) per client release:
    the fixed cost every fresh-JVM call pays. Used to *estimate* the Spark start share
    of client-call time; labelled as an estimate wherever it is used."""
    out = {}
    for release in releases:
        jars = jars_service.classpath(jars_dir, release)
        times, ok = [], True
        for _ in range(repeats):
            t0 = time.monotonic()
            res = spark.run_sql(container, "SELECT 1;", jars, timeout=300)
            times.append(round(time.monotonic() - t0, 2))
            ok = ok and res.ok
        out[release] = {"seconds": times, "min_s": min(times), "ok": ok}
    return out


# --------------------------------------------------------------------------- running

@dataclass
class Runner:
    """Holds the planning contexts (built once) and runs one case at a time."""

    repo: Path
    project: str
    rest_url: str
    jars_dir: Path
    out_dir: Path
    dynamic_dir: Path
    echo: object = print
    _atomic_ctx: object = None
    _stateful_ctx: object = None
    _dynamic_ctx: object = None
    _workloads: dict | None = None
    setup_s: dict = field(default_factory=dict)

    def prepare(self, suites: set[str]) -> None:
        from ..planner import atomic_suite, dynamic_suite, plan as plan_mod
        from ..planner import stateful_suite

        t0 = time.monotonic()
        inputs = plan_mod.load_inputs(self.repo)
        self.setup_s["load_inputs"] = round(time.monotonic() - t0, 2)
        if "atomic" in suites:
            t0 = time.monotonic()
            self._atomic_ctx = atomic_suite.build_context(
                self.repo, inputs, atomic_suite.Settings(capability_policy="measured"))
            self.setup_s["atomic_context"] = round(time.monotonic() - t0, 2)
        if "stateful" in suites:
            t0 = time.monotonic()
            self._stateful_ctx = stateful_suite.build_context(self.repo, inputs, pools=False)
            self.setup_s["stateful_context"] = round(time.monotonic() - t0, 2)
        if "dynamic" in suites:
            t0 = time.monotonic()
            self._dynamic_ctx = dynamic_suite.build_context(self.repo, inputs)
            self._workloads = dynamic_suite.read_workloads(self.dynamic_dir)
            self.setup_s["dynamic_context"] = round(time.monotonic() - t0, 2)

    def _stack(self, record: dict) -> StackContext:
        return StackContext(project=self.project, rest_url=self.rest_url,
                            client_release=record["client"], server_release=record["server"])

    def run_case(self, suite: str, record: dict, out: Path) -> dict:
        """Run one manifest record, writing its evidence under ``out``; returns the
        runner's payload."""
        from ..planner import dynamic_suite, stateful_suite
        from . import atomic_run, dynamic_run, stateful_run

        if suite == "dynamic":
            with timing.phase("plan"):
                spec = dynamic_suite.revalidate_record(self._dynamic_ctx, record,
                                                       self._workloads)
            return dynamic_run.run_records(
                self.repo, self._dynamic_ctx, [spec], self._workloads,
                project=self.project, rest_url=self.rest_url, jars_dir=self.jars_dir,
                out_dir=out, echo=self.echo)[0]
        # Atomic and stateful runners need the stack on the record's server already.
        setup = dynamic_run._reset_server(self._stack(record), record["server"], self.repo)
        timing.event("server_setup", swapped=bool(setup.get("server_reset")))
        if suite == "atomic":
            return atomic_run.run_records(
                self.repo, [record], project=self.project, rest_url=self.rest_url,
                jars_dir=self.jars_dir, out_dir=out, capability_policy="measured",
                echo=self.echo, ctx_plan=self._atomic_ctx)[0]
        with timing.phase("plan"):
            spec = stateful_suite.revalidate_record(self._stateful_ctx, record)
        return stateful_run.run_records(
            self.repo, self._stateful_ctx, [spec], project=self.project,
            rest_url=self.rest_url, jars_dir=self.jars_dir, out_dir=out, echo=self.echo)[0]


def evidence_name(suite: str, record: dict) -> str:
    """The file each runner writes for one record."""
    return f"{suite}_{record['candidate_id']}.json"


def home_servers(cases: list[dict], workers: int) -> list[set[str]]:
    """Start servers split across workers, heaviest first (LPT on case count weighted by
    transitions), deterministic."""
    load: dict[str, float] = {}
    for c in cases:
        load[c["server"]] = load.get(c["server"], 0.0) + 1.0 + c.get("transitions", 0)
    bins: list[tuple[float, int, set]] = [(0.0, i, set()) for i in range(workers)]
    for server in sorted(load, key=lambda s: (-load[s], s)):
        bins.sort(key=lambda b: (b[0], b[1]))
        total, i, members = bins[0]
        members.add(server)
        bins[0] = (total + load[server], i, members)
    return [b[2] for b in sorted(bins, key=lambda b: b[1])]


def worker_order(pending: list[str], by_id: dict, index: int, workers: int) -> list[str]:
    """This worker's own servers in schedule order, then the others' cases from the far
    end (work stealing). Every worker sees every case; the store's claim decides."""
    if workers <= 1:
        return pending
    homes = home_servers([by_id[c] for c in pending], workers)
    mine = [c for c in pending if by_id[c]["server"] in homes[index]]
    rest = [c for c in pending if by_id[c]["server"] not in homes[index]]
    return mine + rest[::-1]


def _server_swaps(summary: dict) -> int:
    return sum(1 for e in summary["events"] if e["event"] == "server_setup" and e["swapped"])


# --------------------------------------------------------------------------- P07 hooks

#: Kill tests (P07): ``ICEBERG_COMPAT_BENCH_KILL=<point>@<case position>`` ends the
#: process with SIGKILL semantics (``os._exit``) at that point of that case. Points:
#: ``before-execution`` (claimed, nothing run), ``during-write`` (seconds into the
#: operation phase, while the client may be committing), ``after-evidence`` (evidence
#: written, terminal commit not made) and ``after-commit``.
KILL_ENV = "ICEBERG_COMPAT_BENCH_KILL"
KILL_POINTS = ("before-execution", "during-write", "after-evidence", "after-commit")


def _kill_spec() -> tuple[str, int] | None:
    raw = os.environ.get(KILL_ENV)
    if not raw:
        return None
    point, _, pos = raw.partition("@")
    if point not in KILL_POINTS:
        raise ValueError(f"{KILL_ENV}: unknown point {point!r}")
    return point, int(pos or 1)


def _die(point: str) -> None:
    print(f"[bench] KILL TEST: process ends at {point}", flush=True)
    os._exit(137)


class _KillDuringWrite(timing.Recorder):
    """Ends the process a few seconds after the case's first operation phase starts."""

    delay_s: float = 3.0

    def enter(self, name: str) -> None:
        super().enter(name)
        if name == "operation" and not getattr(self, "_armed", False):
            self._armed = True
            threading.Timer(self.delay_s, _die, args=("during-write",)).start()


def quarantine_worker_clients(project: str) -> dict:
    """Make sure no client process of an interrupted attempt can still commit: kill
    every Spark JVM in the worker's client container, then verify none is left. Safe
    only because one runner holds the stack (RL-0091 lock)."""
    container = f"{project}-spark"
    before = _cmd("docker", "exec", container, "pgrep", "-af", "org.apache.spark")
    subprocess.run(["docker", "exec", container, "pkill", "-9", "-f", "org.apache.spark"],
                   capture_output=True, timeout=60)
    time.sleep(2)
    left = subprocess.run(["docker", "exec", container, "pgrep", "-f", "org.apache.spark"],
                          capture_output=True, text=True, timeout=60)
    return {"container": container, "processes_before": before[:4000],
            "no_client_process_left": left.returncode == 1,
            "pgrep_after": left.stdout.strip()[:2000]}


def capture_left_state(project: str, rest_url: str) -> dict:
    """What an interrupted attempt left in the fixed case table (wg.t), from sources
    the client cannot touch (catalog DB row, metadata, object listing)."""
    from . import reconciliation

    ctx = StackContext(project=project, rest_url=rest_url)
    try:
        return reconciliation.capture_commit_state(ctx, "t", "wg")
    except Exception as exc:  # noqa: BLE001 - recorded as evidence of the attempt
        return {"errors": [f"{type(exc).__name__}: {exc}"]}


def run_selection(repo: Path, selection: dict, records: dict[str, dict], *,
                  policy: Policy, project: str, rest_url: str, jars_dir: Path,
                  out_dir: Path, dynamic_dir: Path, label: str, repeat: int = 1,
                  echo=print, limit: int | None = None,
                  only_suites: set[str] | None = None, recover: bool = False,
                  worker_index: int = 0, workers: int = 1) -> dict:
    """Run the selected cases (in ``policy.order``) through a durable checkpoint store
    (``out_dir/run.db``): claim, run, write evidence under the attempt's own
    directory, commit TERMINAL. Re-invoking with the same ``out_dir`` resumes. Each
    finished attempt appends one metrics line to ``out_dir/metrics.jsonl``."""
    from . import checkpoint, sql_pool

    # P06: N workers = N driver processes, each on its own stack (one runner per stack,
    # RL-0091), sharing this run's store; claims are atomic, so a case runs once.
    worker = f"w{worker_index}"
    cases = selection["cases"]
    if only_suites:
        cases = [c for c in cases if c["suite"] in only_suites]
    if policy.order == "canonical":
        cases = canonical_order(cases)
    elif policy.order == "scheduled":
        cases = scheduling.schedule(cases)
    else:
        raise ValueError(f"unknown order {policy.order!r}")
    if limit is not None:
        cases = cases[:limit]
    by_id = {c["case_id"]: c for c in cases}
    position = {c["case_id"]: i for i, c in enumerate(cases, start=1)}
    out_dir.mkdir(parents=True, exist_ok=True)

    store = checkpoint.Store(out_dir / "run.db")
    manifest = {
        "label": label, "repeat": repeat, "policy": policy.describe(),
        "selection_version": selection.get("selection_version"),
        "selection_seed": selection.get("seed"),
        "fingerprints": checkpoint.run_fingerprints(
            repo, inputs=selection["inputs"], case_ids=list(by_id),
            policy=policy.describe()),
    }
    mode = store.initialise(manifest, cases)
    resume: dict = {"mode": mode}
    if mode == "resumed":
        resume["terminal_evidence_changed"] = store.verify_terminal()
        if resume["terminal_evidence_changed"]:
            raise checkpoint.ResumeRefused(
                f"terminal evidence missing or changed: {resume['terminal_evidence_changed']}")
        resume["abandoned"] = store.recover_abandoned()
        echo(f"[bench] resume: {resume['abandoned']}")
    if recover:
        resume["recovered"] = []
        for case_id in [r[0] for r in store.db.execute(
                "SELECT case_id FROM cases WHERE state=? ORDER BY position",
                (checkpoint.RECOVERY_REQUIRED,))]:
            q = quarantine_worker_clients(project)
            q["left_state"] = capture_left_state(project, rest_url)
            store.requeue_after_quarantine(case_id, q)
            resume["recovered"].append({"case_id": case_id, "quarantine": q})
            echo(f"[bench] recovered {case_id}: no client left="
                 f"{q['no_client_process_left']}; re-queued as a fresh whole-case attempt")

    kill = _kill_spec()
    runner = Runner(repo=repo, project=project, rest_url=rest_url, jars_dir=jars_dir,
                    out_dir=out_dir, dynamic_dir=dynamic_dir, echo=echo)
    pending = worker_order(store.pending(), by_id, worker_index, workers)
    runner.prepare({by_id[c]["suite"] for c in pending} or {"atomic"})
    sampler = ResourceSampler(project).start()
    # one file per worker: concurrent appends of multi-KB lines could interleave
    metrics_path = out_dir / ("metrics.jsonl" if workers <= 1 else f"metrics.{worker}.jsonl")
    run_start_wall = datetime.now(timezone.utc).isoformat(timespec="seconds")
    t_run = time.monotonic()
    done: list[dict] = []
    pool_stats = None
    stopped: dict | None = None
    try:
        with sql_pool.pooled(policy.session_pool, policy.pool_max_apps) as pool:
            for case_id in pending:
                case = by_id[case_id]
                i = position[case_id]
                record = records[case_id]
                down = stack_down(project)
                if down:
                    # RL-0155: never claim a case on a stack missing a service; the
                    # rest stays PENDING for a run after the stack is restored.
                    stopped = {"reason": "stack service not running", "services": down,
                               "before_case": case_id}
                    echo(f"[bench] STOPPED: {', '.join(down)} not running; "
                         f"remaining cases left PENDING")
                    break
                attempt = store.claim(case_id, worker)
                if attempt is None:
                    continue
                attempt_dir = out_dir / "attempts" / attempt
                evidence = attempt_dir / evidence_name(case["suite"], record)
                store.set_evidence_path(attempt, evidence)
                killing = kill if kill and kill[1] == i else None
                if killing and killing[0] == "before-execution":
                    _die("before-execution")
                queue_wait = time.monotonic() - t_run
                sampler.window()  # discard what happened between cases
                rec = (_KillDuringWrite() if killing and killing[0] == "during-write"
                       else timing.Recorder())
                started = time.monotonic()
                error = None
                payload: dict = {}
                with timing.recording(rec):
                    with timing.phase("case"):
                        try:
                            payload = runner.run_case(case["suite"], record, attempt_dir)
                        except Exception as exc:  # noqa: BLE001 - recorded, run goes on
                            error = f"{type(exc).__name__}: {exc}"[:2000]
                            # Diagnostics only: the attempt stays RECOVERY_REQUIRED.
                            import traceback
                            attempt_dir.mkdir(parents=True, exist_ok=True)
                            (attempt_dir / "harness-exception.txt").write_text(
                                traceback.format_exc())
                wall = time.monotonic() - started
                if killing and killing[0] == "after-evidence":
                    _die("after-evidence")
                down = stack_down(project)
                if down:
                    # RL-0155: a service died during the case; whatever it recorded
                    # may grade the outage. Not committed: RECOVERY_REQUIRED, rerun.
                    error = error or f"stack service not running after the case: {down}"
                    store.fail_attempt(case_id, attempt, error)
                    state = checkpoint.RECOVERY_REQUIRED
                    stopped = {"reason": "stack service not running", "services": down,
                               "after_case": case_id}
                elif checkpoint.evidence_complete(evidence) is not None:
                    store.commit_terminal(case_id, attempt, evidence)
                    state = checkpoint.TERMINAL
                else:
                    store.fail_attempt(case_id, attempt, error or "no complete evidence")
                    state = checkpoint.RECOVERY_REQUIRED
                if killing and killing[0] == "after-commit":
                    _die("after-commit")
                summary = rec.summary()
                line = {
                    "run_label": label, "repeat": repeat, "policy": policy.name,
                    "index": i, "attempt_id": attempt, "state": state, "worker": worker,
                    "project": project,
                    "suite": case["suite"], "case_id": case_id,
                    "candidate_id": case["candidate_id"], "stratum": case["stratum"],
                    "client": case["client"], "server": case["server"],
                    "initial_format": case["initial_format"], "lane": case["lane"],
                    "kind": case["kind"], "session_mode": case["session_mode"],
                    "transitions": case["transitions"], "length": case["length"],
                    "verdict": payload.get("verdict"),
                    "step_verdicts": [s.get("verdict") for s in payload.get("steps") or ()],
                    "driver_error": error,
                    "queue_wait_s": round(queue_wait, 3), "wall_s": round(wall, 3),
                    "server_swaps": _server_swaps(summary),
                    "scheduling_key": scheduling.requirements(case).as_dict(),
                    "timing": summary, "resources": sampler.window(),
                }
                with open(metrics_path, "a") as fh:
                    fh.write(json.dumps(line, sort_keys=True, default=str) + "\n")
                    fh.flush()
                    os.fsync(fh.fileno())
                done.append(line)
                echo(f"[bench {i}/{len(cases)}] {case['suite']:8} {wall:7.1f}s "
                     f"{line['verdict'] or error}  {case_id}")
                if stopped:
                    echo(f"[bench] STOPPED: {', '.join(stopped['services'])} not running")
                    break
            if pool is not None:
                pool_stats = {"applications_started": pool.started, "calls": pool.calls}
    finally:
        sampler.stop()
    total = time.monotonic() - t_run
    counts = store.counts()
    store.close()
    return {
        "label": label, "repeat": repeat, "policy": policy.describe(),
        "started_at": run_start_wall, "wall_s": round(total, 1),
        "cases_attempted_this_invocation": len(done),
        "driver_errors": sum(1 for d in done if d["driver_error"]),
        "store_counts": counts, "resume": resume, "stopped": stopped,
        "setup_s": runner.setup_s, "pool": pool_stats,
        "planned_server_changes": scheduling.server_changes(cases),
        "planned_client_changes": scheduling.client_changes(cases),
        "case_ids": list(by_id),
        "throughput_cases_per_hour": round(len(done) / total * 3600, 2) if total else None,
    }


# --------------------------------------------------------------------------- P09

PASSING = {"PASS_SUPPORTED", "PASS_EXPECTED_REJECTION"}


def progress(run_dir: Path, *, recent: int = 40) -> dict:
    """Progress of a (possibly running) checkpointed run, derived only from durable
    records: the store's states and the per-worker metrics lines. Read-only."""
    from . import checkpoint

    store = checkpoint.Store(run_dir / "run.db")
    try:
        counts = store.counts()
        terminal = store.terminal_records()
        attempts = store.attempts()
    finally:
        store.close()
    metrics = []
    for path in sorted(run_dir.glob("metrics*.jsonl")):
        with open(path) as fh:
            metrics += [json.loads(line) for line in fh if line.strip()]
    metrics.sort(key=lambda m: (m.get("timing") or {}).get("total_s", 0))
    workers = sorted({m.get("worker", "w0") for m in metrics})
    walls = sorted(m["wall_s"] for m in metrics)
    by_suite: dict = {}
    for m in metrics:
        s = by_suite.setdefault(m["suite"], [])
        s.append(m["wall_s"])
    # throughput: completed attempts per hour over the span of the metrics files' mtimes
    started = min((p.stat().st_ctime for p in run_dir.glob("environment*.json")), default=None)
    now = time.time()
    elapsed_h = (now - started) / 3600 if started else None
    remaining = counts["PENDING"] + counts["RUNNING"]
    rate = len(metrics) / elapsed_h if elapsed_h else None
    return {
        "states": counts,
        "attempts": len(attempts),
        "verdicts": dict(sorted(collections.Counter(
            r["verdict"] for r in terminal).items())),
        "workers": workers,
        "wall_s": {"median": walls[len(walls) // 2] if walls else None,
                   "p95": walls[int(0.95 * len(walls))] if walls else None},
        "mean_wall_s_by_suite": {k: round(sum(v) / len(v), 1) for k, v in by_suite.items()},
        "elapsed_h": round(elapsed_h, 2) if elapsed_h else None,
        "throughput_cases_per_h": round(rate, 1) if rate else None,
        "eta_h_since_start": round(remaining / rate, 2) if rate else None,
        # all workers busy from now on: remaining x mean case time / workers
        "eta_h_by_mean_wall": (round(remaining * (sum(walls) / len(walls)) / len(workers)
                                     / 3600, 2) if walls else None),
        "not_passing": [
            {"case_id": r["case_id"], "suite": r["suite"], "verdict": r["verdict"]}
            for r in terminal if r["verdict"] not in PASSING],
    }


# --------------------------------------------------------------------------- P11

def _canon_rows(rows) -> list | None:
    if rows is None:
        return None
    return sorted(json.dumps(r, sort_keys=True, default=str) for r in rows)


def semantic_view(payload: dict) -> dict:
    """What must be identical between two policies for one case (P11). Nondeterministic
    identifiers (timestamps, snapshot ids, physical paths, application ids) are left
    out; relationships that matter are compared through the oracles' own verdicts."""
    steps = []
    for s in payload.get("steps") or ():
        g = s.get("grading") or {}
        steps.append({
            "kind": s.get("kind"), "label": s.get("label"), "verdict": s.get("verdict"),
            "data_match": (s.get("comparison") or {}).get("match"),
            "actual_rows": _canon_rows(s.get("actual_rows")),
            "expected_rows": _canon_rows(s.get("expected_rows")),
            "mutated": (g.get("mutation") or {}).get("mutated"),
            "state_oracle_passed": (g.get("state_oracle") or {}).get("passed"),
            "metadata_oracle_passed": (g.get("metadata_oracle") or {}).get("passed"),
            "expectation_id": g.get("expectation_id"),
        })
    return {"verdict": payload.get("verdict"), "client": payload.get("client"),
            "server": payload.get("server"), "initial_format": payload.get("initial_format"),
            "prepared": (payload.get("root_preparation") or {}).get("prepared"),
            "steps": steps}


def differential(run_a: Path, run_b: Path) -> dict:
    """Compare the terminal evidence of two runs of the same cases, case by case."""
    from . import checkpoint

    def terminal(run: Path) -> dict:
        store = checkpoint.Store(run / "run.db")
        try:
            return {r["case_id"]: r for r in store.terminal_records()}
        finally:
            store.close()

    a, b = terminal(run_a), terminal(run_b)
    rows = []
    for case_id in sorted(set(a) | set(b)):
        if case_id not in a or case_id not in b:
            rows.append({"case_id": case_id, "equal": False,
                         "reason": "terminal in only one run"})
            continue
        va = semantic_view(json.loads(Path(a[case_id]["evidence"]).read_text()))
        vb = semantic_view(json.loads(Path(b[case_id]["evidence"]).read_text()))
        diffs = []
        for k in ("verdict", "client", "server", "initial_format", "prepared"):
            if va[k] != vb[k]:
                diffs.append({"field": k, "a": va[k], "b": vb[k]})
        if len(va["steps"]) != len(vb["steps"]):
            diffs.append({"field": "steps", "a": len(va["steps"]), "b": len(vb["steps"])})
        for i, (sa, sb) in enumerate(zip(va["steps"], vb["steps"])):
            for k in sa:
                if sa[k] != sb[k]:
                    diffs.append({"field": f"steps[{i}].{k}", "a": sa[k], "b": sb[k]})
        rows.append({"case_id": case_id, "equal": not diffs, "diffs": diffs[:20],
                     "verdict_a": va["verdict"], "verdict_b": vb["verdict"]})
    return {"run_a": str(run_a), "run_b": str(run_b), "compared": len(rows),
            "identical": sum(r["equal"] for r in rows),
            "divergent": [r for r in rows if not r["equal"]], "rows": rows}
