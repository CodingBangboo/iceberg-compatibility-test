"""Command-line entry point.

Implements the subset of the handover section 5 command contract that this slice
delivers: ``validate-spec``, ``resolve``, ``fetch-jars``, ``render-env`` and
``doctor``. ``plan``, ``run``, ``replay`` and ``report`` are deliberately absent
rather than stubbed, so no command can imply coverage that does not exist.

Exit codes (handover section 5 requires distinct, machine-readable codes):
  0  success
  1  validation failure / drift
  2  usage or missing input
  3  blocked obligations present (resolution succeeded, execution cannot proceed)
"""

from __future__ import annotations

import argparse
import collections
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from .adapters import capability as capability_files
from .model.pins import canonical_json
from .reports import blockers as blockers_report
from .reports import manifest as run_manifest
from .reports import matrix as matrix_report
from .reports import provenance
from .reports import status as status_report
from .planner import plan as planner
from .planner.workloads import Policy
from .runner import controls
from .runner import execute as executor
from .runner import expected_rejections
from .runner import extensibility
from .runner import extensions
from .runner import interactions
from .runner import failures
from .runner import granularity
from .runner import physical
from .runner import metadata_tables
from .runner import v4_slice
from .runner import replay as replay_runner
from .runner import server_upgrade
from .runner import persistence
from .services import attest, compose, maven
from .services import jars as jars_service
from .services import resolve as resolve_service
from .services.state import StackContext

REPO = Path(__file__).resolve().parent.parent.parent
EXIT_OK, EXIT_VALIDATION, EXIT_USAGE, EXIT_BLOCKED = 0, 1, 2, 3


def _run_id() -> str:
    return "run-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def cmd_validate_spec(args: argparse.Namespace) -> int:
    """Run the research package's own validator, then check spec/ for drift.

    The 14 structural checks are NOT reimplemented here. The package owns the
    inventory; duplicating its assertions would fork it.
    """
    package = REPO / "docs" / "iceberg_compatibility_research_v0.6"
    validator = package / "validate_package.py"
    if not validator.exists():
        print(f"FAIL: validator not found at {validator}", file=sys.stderr)
        return EXIT_USAGE

    print("== research package structural validation ==")
    completed = subprocess.run(
        [sys.executable, "validate_package.py"], cwd=package, capture_output=True, text=True
    )
    sys.stdout.write(completed.stdout)
    if completed.returncode != 0:
        sys.stderr.write(completed.stderr)
        print("FAIL: research package validation failed", file=sys.stderr)
        return EXIT_VALIDATION

    print("\n== imported spec provenance ==")
    importer = subprocess.run(
        [sys.executable, str(REPO / "scripts" / "import_spec.py"), "--check",
         "--spec", str(args.spec)],
        capture_output=True,
        text=True,
    )
    sys.stdout.write(importer.stdout)
    sys.stderr.write(importer.stderr)
    return EXIT_OK if importer.returncode == 0 else EXIT_VALIDATION


def cmd_resolve(args: argparse.Namespace) -> int:
    spec_dir = args.spec
    if not (spec_dir / "phase1" / "version_manifest.json").exists():
        print(
            f"FAIL: {spec_dir}/phase1/version_manifest.json not found; "
            "run scripts/import_spec.py first",
            file=sys.stderr,
        )
        return EXIT_USAGE

    # The frozen main SHA is durable state, recorded in built-images.json when the
    # artifacts were built. Reading it back is what makes `resolve` reproducible from
    # committed state. Taking it only from a flag meant that omitting the flag quietly
    # produced a LESS resolved lockfile -- the pinned-main client and server artifacts
    # silently disappeared and the V4 lane reverted to BLOCKED_ARTIFACT. A guard test
    # caught that; the fix is to stop requiring a human to retype a pin we already
    # froze. An explicit flag still wins, so a deliberate re-pin is still possible.
    v4_commit = args.v4_commit or _frozen_main_commit(args.built_images)
    lockfile = resolve_service.build_lockfile(
        spec_dir=spec_dir,
        infra_pins=args.infra_pins,
        platform=args.platform,
        v4_commit=v4_commit,
        v4_spec_commit=args.v4_spec_commit or v4_commit,
        built_images=args.built_images,
        repo_root=Path.cwd(),
    )

    # Invariant guard before anything is written.
    blockers_report.assert_no_blocked_pass(lockfile)

    body = canonical_json(lockfile)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(json.loads(body), indent=2, sort_keys=True) + "\n")

    run_id = args.run_id or _run_id()
    run_dir = REPO / "artifacts" / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "resolved-lock.json").write_text(
        json.dumps(json.loads(body), indent=2, sort_keys=True) + "\n"
    )
    (run_dir / "blockers.json").write_text(
        json.dumps(list(blockers_report.iter_blockers(lockfile)), indent=2, sort_keys=True) + "\n"
    )
    (run_dir / "BLOCKERS.md").write_text(
        blockers_report.render_markdown(lockfile, run_id) + "\n"
    )
    (run_dir / "run-manifest.json").write_text(
        json.dumps(
            run_manifest.build(run_id, lockfile, "iceberg-compat resolve"),
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )

    counts = lockfile["counts"]
    entries = list(blockers_report.iter_blockers(lockfile))
    # An obligation that upstream simply has not implemented is retained in the ledger
    # but is NOT a harness blocker, and printing it as BLOCKED overstates our gaps.
    blocked = [b for b in entries if not b.get("not_a_harness_blocker")]
    upstream = [b for b in entries if b.get("not_a_harness_blocker")]
    print(f"wrote {args.output}")
    print(f"wrote {run_dir}/resolved-lock.json, blockers.json, BLOCKERS.md, run-manifest.json")
    print(
        f"clients resolved {counts['client_resolved']}/{counts['client_candidates']}  "
        f"servers resolved {counts['server_resolved']}/{counts['server_candidates']}  "
        f"blockers {len(blocked)}"
    )
    for blocker in blocked:
        print(f"  BLOCKED  {blocker['subject']}: {blocker['status']}")
    for blocker in upstream:
        print(f"  UPSTREAM {blocker['subject']}: {blocker['status']}")
    return EXIT_BLOCKED if blocked else EXIT_OK


def cmd_fetch_jars(args: argparse.Namespace) -> int:
    lockfile = json.loads(args.lock.read_text())
    releases = args.releases or [
        pin["iceberg_version"]
        for pin in lockfile["axes"]["iceberg_client_release"]
        if pin["status"] == "RESOLVED"
    ]
    failed = False
    for release in releases:
        try:
            manifest = jars_service.fetch(lockfile, release, args.jars_dir)
        except maven.ArtifactUnavailable as exc:
            print(f"BLOCKED_ARTIFACT  {release}: {exc.detail}", file=sys.stderr)
            failed = True
            continue
        total = sum(int(j["bytes"]) for j in manifest["jars"])
        print(
            f"ok  {release}: {len(manifest['jars'])} jars, {total / 1e6:.1f} MB, "
            f"verified via {manifest['jars'][0]['verified_with']}"
        )
    try:
        support = jars_service.fetch_support(args.jars_dir)
    except maven.ArtifactUnavailable as exc:
        print(f"BLOCKED_ARTIFACT  support jars: {exc.detail}", file=sys.stderr)
        return EXIT_BLOCKED
    for j in support:
        print(f"ok  {jars_service.SUPPORT_DIR}: {j['file']} {j['bytes'] / 1e6:.1f} MB, "
              "sha256 verified")
    return EXIT_BLOCKED if failed else EXIT_OK


def cmd_render_env(args: argparse.Namespace) -> int:
    """Generate infra/compose/.env from the lockfile. Digests are never hand-typed."""
    lockfile = json.loads(args.lock.read_text())
    images = lockfile["supporting_infrastructure"]["images"]
    servers = {
        pin["iceberg_version"]: pin
        for pin in lockfile["axes"]["iceberg_catalog_server_release"]
    }

    def server_image_for(release: str) -> str | int:
        pin = servers.get(release)
        if pin is None:
            print(f"FAIL: server release {release} not in lockfile", file=sys.stderr)
            return EXIT_USAGE
        if pin["status"] == "RESOLVED":
            return str(pin["image_ref"])
        built = _built_images().get(release) or {}
        if built.get("status") != "RESOLVED":
            print(
                f"FAIL: server {release} is {pin['status']} and no local build "
                f"exists. Run scripts/build_server_images.sh {release}",
                file=sys.stderr,
            )
            return EXIT_BLOCKED
        return str(built["image"])

    # --server-image is for CONTROL LANES only: an image that is deliberately not one
    # of the attested axis pins, such as the native-arm64 build used to test that a
    # verdict does not depend on the host architecture. It is spelled out in the
    # generated file so a control lane can never be mistaken for the attested stack.
    platform = getattr(args, "platform", None) or lockfile["platform"]
    override = getattr(args, "server_image", None)
    if override:
        server_image = override
    else:
        server_image = server_image_for(args.server)
        if isinstance(server_image, int):
            return server_image

    # The second server of the `control` profile. It shares this stack's Postgres and
    # warehouse, so one client can read ONE table through two server releases with
    # nothing changing in between. Defaults to the server under test, which makes the
    # profile a no-op control rather than silently inventing a comparison.
    # getattr, not attribute access: three call sites build this Namespace by hand
    # (`doctor`-style lanes and replay), and a new required attribute would break them
    # at run time rather than at import. The defaults here are argparse's defaults.
    server_b = getattr(args, "server_b", None) or args.server
    server_image_b = server_image_for(server_b)
    if isinstance(server_image_b, int):
        return server_image_b

    def ref(name: str) -> str:
        entry = images[name]
        if entry["status"] != "RESOLVED":
            raise SystemExit(f"supporting image {name} is {entry['status']}")
        # The attested stack runs the platform-specific digest. An architecture
        # control lane must use the INDEX digest instead, or Docker is handed an
        # amd64 manifest and told to run it as arm64. Still digest-pinned either way.
        if platform != lockfile["platform"]:
            available = entry.get("available_platforms") or []
            if available and platform not in available:
                print(
                    f"FAIL: supporting image {name} is not published for {platform}; "
                    f"available: {available}",
                    file=sys.stderr,
                )
                raise SystemExit(EXIT_BLOCKED)
            return str(entry.get("index_ref") or entry["image_ref"])
        return str(entry["image_ref"])

    control_banner = ""
    if override or platform != lockfile["platform"]:
        control_banner = (
            "#\n"
            "# CONTROL LANE -- NOT the attested stack. "
            f"platform={platform}"
            + (f", server image overridden to {server_image}" if override else "")
            + "\n# Results from this lane are a control (does a verdict depend on the\n"
            "# host architecture?), never evidence for a client x server census cell.\n"
        )

    content = f"""# GENERATED by `iceberg-compat render-env` -- do not hand-edit.
# Digests come from resolved-lock.json; a hand-typed digest is an unverified pin.
{control_banner}
ICEBERG_CLIENT_VERSION={args.client}
ICEBERG_SERVER_IMAGE={server_image}
SPARK_IMAGE={ref('spark')}
OBJECT_STORE_IMAGE={ref('object_store')}
CATALOG_DB_IMAGE={ref('catalog_db')}
PLATFORM={platform}
AWS_ACCESS_KEY_ID=admin
AWS_SECRET_ACCESS_KEY=password
AWS_REGION=us-east-1
REST_PORT={args.rest_port}
COMPOSE_PROJECT_NAME={args.project}

# --- `control` profile. Controls, never version axes; see docker-compose.yml. ---
ICEBERG_SERVER_IMAGE_B={server_image_b}
CONTROL_CATALOG_IMAGE={ref('control_catalog')}
REST_B_PORT={getattr(args, "rest_b_port", "8182")}
CONTROL_CATALOG_PORT={getattr(args, "control_catalog_port", "8183")}
"""
    args.output.write_text(content)
    print(
        f"wrote {args.output}  (client={args.client} server={args.server} "
        f"control-profile server-b={server_b})"
    )
    return EXIT_OK


def _frozen_main_commit(built_images: Path | None) -> str | None:
    """The apache/iceberg main commit frozen when the V4 artifacts were built."""
    path = built_images or (REPO / "infra" / "server" / "built-images.json")
    if not Path(path).exists():
        return None
    images = (json.loads(Path(path).read_text()).get("images") or {}).values()
    for entry in images:
        if entry.get("lane") == "experimental-v4-main" and entry.get("status") == "RESOLVED":
            return entry.get("source_commit")
    return None


def _built_images() -> dict:
    path = REPO / "infra" / "server" / "built-images.json"
    if not path.exists():
        return {}
    return json.loads(path.read_text()).get("images") or {}


def cmd_doctor(args: argparse.Namespace) -> int:
    project = args.project
    record = attest.attest_combination(
        client_release=args.client,
        server_release=args.server,
        server_image=args.server_image or "(from .env)",
        spark_container=f"{project}-spark",
        rest_container=f"{project}-rest",
        rest_url=args.rest_url,
        jars_dir=args.jars_dir,
        table_format=args.format,
    )
    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "attestation"
    out_dir.mkdir(parents=True, exist_ok=True)
    name = f"client-{args.client}_server-{args.server}_v{args.format}.json"
    (out_dir / name).write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")

    checks = record["checks"]
    comparison = checks["base_fixture_smoke"]["comparison"]
    print(f"client {args.client} x server {args.server} (format V{args.format})")
    print(f"  jar checksums     : {'ok' if not checks['client_jar_checksums']['failures'] else checks['client_jar_checksums']['failures']}")
    print(f"  /v1/config        : {checks['catalog_config'].get('status')}")
    print(f"  effective runtime : {checks['effective_client_runtime']['reported']}")
    print(f"  base smoke        : exit={checks['base_fixture_smoke']['sql_exit']} rows={comparison['actual_count']}/{comparison['expected_count']} match={comparison['match']}")
    print(f"  => attested       : {record['attested']}  ({record['status']})")
    print(f"  evidence          : {out_dir / name}")
    if not record["attested"]:
        for line in checks["base_fixture_smoke"]["stderr_tail"]:
            print(f"    {line}", file=sys.stderr)
    return EXIT_OK if record["attested"] else EXIT_BLOCKED


def cmd_status(args: argparse.Namespace) -> int:
    """Regenerate STATUS.md from spec/, the lockfile and run artifacts.

    Refuses (exit 2, nothing written) when the artifacts it derives from are absent,
    instead of silently dropping rows (O4). `--artifacts` or $ICEBERG_COMPAT_ARTIFACTS
    points a worktree at the primary checkout's evidence.
    """
    artifacts = status_report.resolve_artifacts(REPO, args.artifacts)
    try:
        content = status_report.render_markdown(REPO, artifacts)
        data = status_report.collect(REPO, artifacts)
    except status_report.MissingArtifacts as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        print(f"  {args.output} was NOT written", file=sys.stderr)
        return EXIT_USAGE
    args.output.write_text(content + "\n")
    print(f"wrote {args.output}")
    print(
        f"  pins: client {data['pins']['client_resolved']}/{data['pins']['client_candidates']}"
        f"  server {data['pins']['server_resolved']}/{data['pins']['server_candidates']}"
    )
    print(
        f"  attested pairs: {data['census_pairs_attested']}/{data['census_pairs']}"
        f"  (rows attested: {sum(1 for a in data['attestations'] if a['attested'])}/"
        f"{len(data['attestations'])})"
    )
    print(f"  executed obligations: {data['executed_obligations']}")
    missing = [g['gate'] for g in data['gates'] if g['evidence'] and not g['evidence_present']]
    if missing:
        print(f"  WARNING gates with missing evidence: {missing}", file=sys.stderr)
    return EXIT_OK


def cmd_gate3(args: argparse.Namespace) -> int:
    """Phase 3 acceptance gate 3: persistence across a same-pin server replacement."""
    ctx = StackContext(
        project=args.project,
        rest_url=args.rest_url,
        client_release=args.client,
        server_release=args.server,
    )
    evidence = persistence.run(
        ctx,
        jars_dir=args.jars_dir,
        table_format=args.format,
        run_negative_control=not args.skip_negative_control,
    )

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"gate3-persistence_client-{args.client}_server-{args.server}.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")

    print(f"gate 3 (persistence) -- client {args.client} / server {args.server} / V{args.format}")
    for gate in evidence.get("gates", []):
        mark = "PASS" if gate["passed"] else "FAIL"
        print(f"  [{mark}] {gate['name']}")
    negative = evidence.get("negative_control") or {}
    if negative.get("skipped"):
        print("  [SKIP] negative_control (gate cannot pass without it)")
    else:
        mark = "PASS" if negative.get("correctly_detected") else "FAIL"
        print(f"  [{mark}] negative_control_empty_db: {negative.get('explanation')}")
    print(f"  => gate 3: {'PASSED' if evidence.get('passed') else 'NOT PASSED'}")
    print(f"  evidence: {out_path}")
    return EXIT_OK if evidence.get("passed") else EXIT_BLOCKED


def cmd_plan(args: argparse.Namespace) -> int:
    """Generate obligations and plans. Planning is not execution."""
    inputs = planner.load_inputs(REPO, execution_subset=args.execution_subset)
    policy = Policy(
        max_semantic_operations=args.max_operations,
        max_binary_transitions=args.max_transitions,
    )
    export_handle = export_digest = None
    exported = 0
    on_plan = None
    if getattr(args, "export", None):
        import hashlib

        from .planner import export as plan_export
        from .planner import atomic_suite as _atomic

        refs = _atomic.export_refs(REPO)
        args.export.parent.mkdir(parents=True, exist_ok=True)
        export_handle = args.export.open("wb")
        export_digest = hashlib.sha256()

        def on_plan(obligation, root, schedule):
            nonlocal exported
            line = (canonical_json(planner.export_plan_record(
                inputs, obligation, root, schedule, refs)) + "\n").encode()
            export_digest.update(line)
            export_handle.write(line)
            exported += 1
    try:
        ledger, obligations = planner.generate(
            inputs,
            policy=policy,
            max_workloads=args.max_workloads,
            max_transitions_for_paths=args.max_transitions,
            full_atomic=args.full_atomic,
            capability_policy=args.capability_policy,
            on_plan=on_plan,
        )
    finally:
        if export_handle is not None:
            export_handle.close()

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    ledger_path = out_dir / "coverage-ledger.json"
    ledger_path.write_text(json.dumps(ledger.as_dict(), indent=2, sort_keys=True) + "\n")
    if args.output:
        args.output.write_text(
            "\n".join(canonical_json(o.as_dict()) for o in obligations) + "\n"
        )

    summary = ledger.summary()
    print("coverage ledger")
    for key in (
        "inventory_operations", "operation_readiness",
        "configuration_cells", "directed_edges", "raw_obligations",
    ):
        print(f"  {key:38} {summary[key]}")
    print(f"  {'by_status':38} {summary['by_status']}")
    print(f"  {'by_mode':38} {summary['by_mode']}")
    print(f"  {'by_initial_format':38} {summary['by_initial_format']}")
    print(f"  {'by_direction':38} {summary['by_direction']}")
    print(f"  {'by_provenance':38} {summary['by_provenance']}")
    print(f"  {'admitted / with_case_id':38} {summary['admitted']} / {summary['with_case_id']}")
    print(f"  {'executed':38} {summary['executed']}   <- planning is not execution")
    record = ledger.capability_evidence or {}
    print(f"  {'capability evidence':38} {record.get('entries_total')} entries in "
          f"{len(record.get('files') or {})} files, policy={record.get('policy')} "
          f"tiers={record.get('tiers')}")
    print(f"  wrote {ledger_path}")
    if args.output:
        print(f"  wrote {args.output}")
    if export_handle is not None:
        print(f"  exported {exported} fully specified stateful/dynamic plans "
              f"sha256 {export_digest.hexdigest()} -> {args.export}")
    return EXIT_OK


def cmd_revalidate(args: argparse.Namespace) -> int:
    """D20: re-decide execution admission of a registered plan suite under current
    evidence (after `capability-record`). Candidate IDs never change; a different
    candidate set is suite drift and is refused."""
    from .planner import revalidate

    registered = [json.loads(line) for line in args.registered.read_text().splitlines()
                  if line.strip()]
    inputs = planner.load_inputs(REPO, execution_subset=args.execution_subset)
    policy = Policy(max_semantic_operations=args.max_operations,
                    max_binary_transitions=args.max_transitions)
    _ledger, obligations = planner.generate(
        inputs, policy=policy, max_workloads=args.max_workloads,
        max_transitions_for_paths=args.max_transitions, full_atomic=args.full_atomic,
        capability_policy=args.capability_policy)
    regenerated = [o.as_dict() for o in obligations]
    result = revalidate.diff(registered, regenerated)
    print(json.dumps(result, indent=2, sort_keys=True))
    if not result["same_candidate_set"]:
        print("REFUSED: the regenerated candidate set differs from the registered one "
              "(suite drift: regenerate and re-register, do not revalidate)", file=sys.stderr)
        return EXIT_VALIDATION
    if args.output:
        args.output.write_text("\n".join(canonical_json(o) for o in regenerated) + "\n")
        print(f"  wrote {args.output}")
    return EXIT_OK


def cmd_execute(args: argparse.Namespace) -> int:
    """Execute representative generated plans against the running stack (WG-12/13)."""
    inputs = planner.load_inputs(REPO)
    selected = planner.representative_plans(
        inputs,
        client=args.client,
        server=args.server,
        upgrade_to_server=args.upgrade_to_server,
        table_format=args.format,
        capability_policy=args.capability_policy,
        operations=tuple(args.operation) if args.operation else None,
    )
    if args.operation:
        # Say which asked-for operation produced no admitted plan, rather than
        # silently running fewer (Batch A).
        planned = {e["workload"].actions[0].operation_id for e in selected}
        for operation_id in dict.fromkeys(args.operation):
            if operation_id not in planned:
                print(f"  [NO PLAN] {operation_id}: no adapter, or no admitted binding "
                      f"at client {args.client} x server {args.server} V{args.format}",
                      file=sys.stderr)
    if args.kind:
        selected = [e for e in selected if e["kind"] == args.kind]
    if not selected:
        print("no admitted representative plans for that selection", file=sys.stderr)
        return EXIT_BLOCKED

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "execution"
    out_dir.mkdir(parents=True, exist_ok=True)
    # The expected-rejection registry, bound to HEAD at run start (O1, D9). An
    # uncommitted registry is loaded EMPTY, so nothing can be graded as expected.
    expectations, expectation_provenance = expected_rejections.load_for_run(REPO)
    if not expectation_provenance["registry_committed_at_head"]:
        print("WARNING: spec/expected_rejections/ differs from HEAD; no rejection "
              "will be graded as expected in this run", file=sys.stderr)

    results = []
    for entry in selected:
        obligation = entry["obligation"]
        ctx = StackContext(
            project=args.project, rest_url=args.rest_url,
            client_release=args.client, server_release=args.server,
        )
        try:
            prepared = executor.prepare_root(
                ctx, entry["root"], args.jars_dir, table_format=args.format
            )
            result = executor.execute_plan(
                ctx,
                candidate_id=obligation.candidate_id,
                case_id=obligation.case_id,
                mode=obligation.mode,
                schedule=entry["schedule"],
                root=entry["root"],
                registry=entry["registry"],
                evidence=entry["evidence"],
                jars_dir=args.jars_dir,
                repo=REPO,
                initial_format=args.format,
                inject_wrong_expectation=args.mutate,
                expectations=expectations,
                expectation_provenance=expectation_provenance,
                capability_tier=entry["capability_tier"],
                capability_provenance=capability_files.run_provenance(
                    REPO, entry["capability_evidence"]),
            )
        except subprocess.TimeoutExpired as exc:
            # RL-0029, second layer: a client timeout anywhere in a case (root
            # preparation, a read-back) is that case's INCONCLUSIVE_INFRA; the run
            # continues with the next case instead of aborting.
            prepared = {"prepared": None, "timeout_s": exc.timeout}
            result = executor.ExecutionResult(
                case_id=obligation.case_id, candidate_id=obligation.candidate_id,
                mode=obligation.mode, client=args.client, server=args.server,
                initial_format=args.format, verdict=executor.INCONCLUSIVE_INFRA,
                reason=f"a client call did not finish within {exc.timeout}s; case not graded",
            )
        payload = result.as_dict()
        payload["kind"] = entry["kind"]
        # Recorded so `capability-record` can refuse a mutation run (WG-13).
        payload["mutation_test"] = bool(args.mutate)
        payload["root_preparation"] = prepared
        payload["workload"] = entry["workload"].describe()
        payload["provenance"] = list(entry["workload"].provenance)
        (out_dir / f"{entry['kind']}_{obligation.candidate_id}.json").write_text(
            json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n"
        )
        results.append((entry["kind"], result))

        print(f"{entry['kind']}  ({obligation.mode}, provenance={entry['workload'].provenance})")
        print(f"  workload: {entry['workload'].describe()}")
        for step in result.steps:
            print(f"    [{step.verdict:24}] {step.kind:10} {step.label}")
        print(f"  => {result.verdict}")

        # Each case is disposable: reset the stack's server pin for the next one.
        if args.upgrade_to_server and obligation.mode == "dynamic":
            transitions_mod = __import__(
                "iceberg_compat.runner.transitions", fromlist=["replace_server"]
            )
            transitions_mod.replace_server(ctx, args.server, REPO)

    print(f"\nevidence: {out_dir}")
    failed = [k for k, r in results if r.verdict.startswith("FAIL")]
    if args.mutate:
        # The mutation test INVERTS the expectation: a failure is the pass condition.
        detected = [k for k, r in results if r.verdict == "FAIL_CORRECTNESS"]
        print(f"mutation test: {len(detected)}/{len(results)} plans detected the wrong expectation")
        return EXIT_OK if detected else EXIT_VALIDATION
    return EXIT_BLOCKED if failed else EXIT_OK


def cmd_capability_record(args: argparse.Namespace) -> int:
    """Turn an execute run's atomic evidence into spec/capability entries (D11)."""
    from .adapters import capability_recorder

    artifacts = status_report.resolve_artifacts(REPO, args.artifacts)
    try:
        outcome = capability_recorder.record_run(
            REPO, artifacts, args.run, write=not args.dry_run)
    except capability_recorder.RecorderError as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        print("  nothing was written", file=sys.stderr)
        return EXIT_VALIDATION
    for item in outcome["recorded"]:
        print(f"  [RECORD] {item['file']}: {item['key']}  <- {item['run']}")
    for item in outcome["already_recorded"]:
        print(f"  [SAME  ] {item['key']} already recorded")
    for item in outcome["skipped"]:
        print(f"  [SKIP  ] {item['file']}: {item['reason']}")
    print(f"recorded {len(outcome['recorded'])}, already {len(outcome['already_recorded'])}, "
          f"skipped {len(outcome['skipped'])}"
          + ("  (dry run: nothing written)" if args.dry_run else ""))
    if outcome["recorded"] and not args.dry_run:
        print("spec/ changed: re-freeze with scripts/spec_freeze.py before committing")
    return EXIT_OK


def cmd_gate5(args: argparse.Namespace) -> int:
    """Phase 3 acceptance gate 5: upgrade extensions, reported separately."""
    inputs = planner.load_inputs(REPO)

    def bring_up(client: str, server: str) -> bool:
        """Render the env for the starting pins and bring the stack up clean."""
        rendered = cmd_render_env(
            argparse.Namespace(
                lock=REPO / "resolved-lock.json", client=client, server=server,
                project=args.project, rest_port="8181",
                output=REPO / "infra" / "compose" / ".env",
            )
        )
        if rendered != EXIT_OK:
            return False
        compose.down(args.project, volumes=True)
        try:
            compose.up(args.project)
        except compose.ComposeError:
            return False
        return compose.wait_healthy(f"{args.project}-rest")

    evidence = extensions.run(
        repo=REPO,
        jars_dir=args.jars_dir,
        clients=inputs.clients,
        servers=inputs.servers,
        c_old=args.client_old, c_new=args.client_new,
        s_old=args.server_old, s_new=args.server_new,
        project=args.project, rest_url=args.rest_url,
        table_format=args.format, only=args.only,
        bring_up=bring_up,
        capability_policy=args.capability_policy,
    )

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "gate5-upgrade-extensions.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")

    print("gate 5 (upgrade extensions) -- separately reported lane")
    for record in evidence["paths"]:
        mark = "PASS" if str(record.get("verdict", "")).startswith("PASS") else "FAIL"
        print(f"  [{mark}] {record['key']:26} {record.get('verdict','?'):24} {record['description']}")
        if record.get("transitions_executed"):
            print(
                f"         transitions={record['transitions_executed']}"
                f" volumes_preserved={record.get('volumes_preserved')}"
                f" intermediate_validated={record.get('intermediate_state_validated')}"
            )
        if record.get("reason"):
            print(f"         reason: {record['reason']}")
    print(f"  lanes: {evidence['lanes']}")
    print(f"  all four directions executed: {evidence['all_four_directions_executed']}")
    print(f"  placement variants: {evidence['placement_variants']}")
    print(f"  no-write control present: {evidence['no_write_control_present']}")
    print(f"  => gate 5: {'PASSED' if evidence['passed'] else 'NOT PASSED'}")
    print(f"  evidence: {out_path}")
    return EXIT_OK if evidence["passed"] else EXIT_BLOCKED


def cmd_gate6(args: argparse.Namespace) -> int:
    """Phase 3 acceptance gate 6: Spark cross-version interactions."""
    ctx = StackContext(
        project=args.project, rest_url=args.rest_url,
        client_release=args.client_old, server_release=args.server,
    )
    evidence = interactions.run(
        ctx,
        c_old=args.client_old, c_new=args.client_new,
        jars_dir=args.jars_dir, table_format=args.format,
        skip_coexistence=args.skip_coexistence,
    )

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "gate6-cross-version-interactions.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")

    print("gate 6 (Spark cross-version interactions) -- interaction lane")
    for lane in evidence["lanes"]:
        mark = "PASS" if str(lane.get("verdict", "")).startswith("PASS") else "FAIL"
        if lane["lane"] == "coexistence":
            print(f"  [{mark}] coexistence  {lane['actor_a_release']} <-> {lane['actor_b_release']}  {lane.get('verdict')}")
            print(f"         both live: {lane.get('both_sessions_started')}"
                  f"  A alive while B acts: {lane.get('a_alive_while_b_acts')}"
                  f"  provenance: {lane.get('actor_provenance_recorded')}")
            for key in ("b_sees_a_rows", "b_after_own_write", "a_sees_b_rows_after_refresh"):
                comparison = lane.get(key) or {}
                print(f"         {key:30} rows {comparison.get('actual_count')}/{comparison.get('expected_count')} match={comparison.get('match')}")
        else:
            print(f"  [{mark}] {lane['direction']:12} producer={lane['producer_release']} target={lane['target_release']}  {lane.get('verdict')}")
            for key in ("target_read_comparison", "target_modify_comparison",
                        "producer_refresh_comparison"):
                comparison = lane.get(key) or {}
                print(f"         {key:30} rows {comparison.get('actual_count')}/{comparison.get('expected_count')} match={comparison.get('match')}")
        if lane.get("reason"):
            print(f"         reason: {lane['reason']}")
    print(f"  both directions executed: {evidence['both_directions_executed']}")
    print(f"  coexistence executed:     {evidence['coexistence_executed']}")
    print(f"  total transitions:        {evidence['total_transitions']}  <- alternation is not a replacement")
    print(f"  second engine introduced: {evidence['second_engine_introduced']}")
    print(f"  => gate 6: {'PASSED' if evidence['passed'] else 'NOT PASSED'}")
    print(f"  evidence: {out_path}")
    return EXIT_OK if evidence["passed"] else EXIT_BLOCKED


def cmd_gate4(args: argparse.Namespace) -> int:
    """Phase 3 acceptance gate 4: server-only upgrade, both session lanes."""
    def bring_up(client: str, server: str) -> bool:
        rendered = cmd_render_env(
            argparse.Namespace(
                lock=REPO / "resolved-lock.json", client=client, server=server,
                project=args.project, rest_port="8181",
                output=REPO / "infra" / "compose" / ".env",
            )
        )
        if rendered != EXIT_OK:
            return False
        compose.down(args.project, volumes=True)
        try:
            compose.up(args.project)
        except compose.ComposeError:
            return False
        return compose.wait_healthy(f"{args.project}-rest")

    evidence = server_upgrade.run(
        repo=REPO, jars_dir=args.jars_dir, client=args.client,
        server_from=args.server_from, server_to=args.server_to,
        project=args.project, rest_url=args.rest_url, table_format=args.format,
        bring_up=bring_up,
        lanes=tuple(args.lanes.split(",")),
    )

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "gate4-server-only-upgrade.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")

    print(f"gate 4 (server-only upgrade) -- client {args.client} pinned throughout")
    for lane in evidence["lanes"]:
        mark = "PASS" if str(lane.get("verdict", "")).startswith("PASS") else "FAIL"
        print(f"  [{mark}] {lane['lane']:22} {lane.get('verdict')}")
        if lane.get("same_session_spanned_upgrade") is not None:
            print(f"         same session spanned upgrade: {lane['same_session_spanned_upgrade']}"
                  f"  (app {str(lane.get('application_id_before'))[-12:]})")
            print(f"         session alive at barrier/after: "
                  f"{lane.get('session_alive_at_barrier')}/{lane.get('session_alive_after_upgrade')}")
        durability = lane.get("durability_before_mutation") or {}
        if durability:
            print(f"         durability before mutation: "
                  f"{durability.get('total', 0) - durability.get('failures', 0)}/{durability.get('total')} checks")
        for key in ("preserved_state_before_mutation", "historical_snapshot_read",
                    "after_marked_append", "historical_unchanged_by_append"):
            comparison = lane.get(key)
            if comparison:
                print(f"         {key:34} rows {comparison['actual_count']}/{comparison['expected_count']} match={comparison['match']}")
        if lane.get("reason"):
            print(f"         reason: {lane['reason']}")
        if lane.get("step_errors"):
            print(f"         step errors: {lane['step_errors']}")
    print(f"  retained lane executed: {evidence['retained_lane_executed']}")
    print(f"  fresh lane executed:    {evidence['fresh_lane_executed']}")
    print(f"  => gate 4: {'PASSED' if evidence['passed'] else 'NOT PASSED'}")
    print(f"  evidence: {out_path}")
    return EXIT_OK if evidence["passed"] else EXIT_BLOCKED


def cmd_gate7(args: argparse.Namespace) -> int:
    """Phase 3 acceptance gate 7: operation granularity."""
    ctx = StackContext(
        project=args.project, rest_url=args.rest_url,
        client_release=args.client, server_release=args.server,
    )
    evidence = granularity.run(
        ctx, jars_dir=args.jars_dir, repo=REPO, table_format=args.format, only=args.only
    )

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "gate7-operation-granularity.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")

    print(f"gate 7 (operation granularity) -- V{args.format}, "
          f"client {args.client} / server {args.server}")
    for behaviour in evidence["behaviours"]:
        mark = "PASS" if str(behaviour["verdict"]).startswith("PASS") else "FAIL"
        print(f"  [{mark}] {behaviour['key']:26} {behaviour['verdict']:26} "
              f"{behaviour['operation_id']}")
        for name, assertion in behaviour["assertions"].items():
            flag = "ok  " if assertion["passed"] else "FAIL"
            print(f"         {flag} {name}")
            if not assertion["passed"]:
                print(f"              expected={assertion['expected']}")
                print(f"              actual  ={assertion['actual']}")
        if behaviour.get("reason"):
            print(f"         reason: {behaviour['reason']}")
    print("  mutation tests (a PASS means the harness correctly FAILED):")
    for mutation in evidence["mutation_tests"]:
        mark = "PASS" if mutation["detected"] else "FAIL"
        print(f"    [{mark}] {mutation['mutation']:32} -> {mutation['verdict_observed']}"
              f"  via {mutation['failing_assertions']}")
    print(f"  reserved IDs all in inventory: {evidence['all_ids_in_inventory']}")
    print(f"  reserved test IDs all match:   {evidence['all_test_ids_match']}")
    print(f"  => gate 7: {'PASSED' if evidence['passed'] else 'NOT PASSED'}")
    print(f"  evidence: {out_path}")
    return EXIT_OK if evidence["passed"] else EXIT_BLOCKED


def cmd_provenance(args: argparse.Namespace) -> int:
    """Gate 10, the half that does not need a second machine."""
    report = provenance.audit(REPO)
    print("Reconstruction audit\n")
    print(f"  {report['question']}")
    print(f"  ANSWER: {report['answer'].upper()}\n")
    for route, count in report["counts"].items():
        print(f"    {route:38} {count}")
    if report["unreconstructible"]:
        print("\n  UNRECONSTRUCTIBLE:")
        for item in report["unreconstructible"]:
            print(f"    {item['artifact']}: {item['evidence']}")
    print(f"\n  SCOPE LIMIT: {report['scope_limit']}")

    # No run directory unless one is asked for: this runs on every commit via
    # check.sh, and a fresh timestamped directory per check is just clutter.
    if args.run_id:
        out = REPO / "artifacts" / args.run_id
    else:
        out = REPO / "artifacts"
    out.mkdir(parents=True, exist_ok=True)
    target = out / "provenance-audit.json"
    target.write_text(json.dumps(report, indent=2, sort_keys=True, default=str) + "\n")
    print(f"\n  wrote {target}")
    return EXIT_OK if report["reconstructible"] else EXIT_BLOCKED


def cmd_q2(args: argparse.Namespace) -> int:
    """Q2 investigation: old client + new server metadata-table rejection."""
    ctx = StackContext(project=args.project, rest_url=args.rest_url)
    evidence = metadata_tables.run(
        ctx, jars_dir=args.jars_dir, repo=REPO,
        oldest=args.oldest, newest=args.newest,
        control_catalog_port=args.control_catalog_port,
    )

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "q2-metadata-tables.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n"
    )
    (REPO / "findings").mkdir(exist_ok=True)
    (REPO / "findings" / "Q2-metadata-table-rejection.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n"
    )

    print("Q2 investigation -- metadata-table rejection across version skew\n")
    for cell in evidence["cells"]:
        tag = "CONTROL" if cell["is_same_version_control"] else "CROSS  "
        print(f"  [{tag}] {cell['cell']}: {cell.get('verdict')}")
        if cell.get("reason"):
            print(f"            {cell['reason']}")
        if cell.get("metadata_tables_failed") is not None:
            print(f"            ok={cell['metadata_tables_ok']}")
            print(f"            failed={cell['metadata_tables_failed']}")
            if cell.get("metadata_tables_not_run"):
                print(f"            not run={cell['metadata_tables_not_run']}")
            iv = cell.get("independent_verification") or {}
            if iv.get("ok"):
                print(f"            storage shows {iv['snapshot_count']} snapshots "
                      "(so a failure is a read failure, not an empty table)")

    print("\n  direct server probes (no Iceberg client in the request path):")
    for server, probe in (evidence.get("server_path_probes") or {}).items():
        print(f"    server {server}:")
        for name, form in probe["forms"].items():
            flag = "SUSPICIOUS-PATH" if form["suspicious_path_character"] else ""
            print(f"      {name:22} HTTP {form['http_status']:4} {flag}")

    jdbc = evidence.get("jdbc_control") or {}
    print(f"\n  JDBC control (no REST): {jdbc.get('conclusion')}")

    dual = evidence.get("concurrent_dual_server") or {}
    if dual.get("available"):
        print("\n  two server releases running at once, same Postgres and warehouse:")
        for name, row in dual["servers"].items():
            print(f"    {name:7} {row['server_release']:48} "
                  f"plain={'ok' if row['plain_read_ok'] else 'FAIL'} "
                  f"metadata={'ok' if row['metadata_read_ok'] else 'FAIL'}")
        print(f"    -> {dual['conclusion']}")
    else:
        print(f"\n  dual-server control: not available ({dual.get('note')})")

    second = evidence.get("second_rest_implementation") or {}
    if second.get("available") and second.get("usable_as_control"):
        print(f"\n  second REST implementation ({second['catalog_kind']}):")
        print(f"    metadata tables ok    : {second.get('metadata_tables_ok')}")
        print(f"    metadata tables failed: {second.get('metadata_tables_failed')}")
        print(f"    -> {second.get('conclusion')}")
    else:
        print(f"\n  second REST implementation: not available "
              f"({second.get('note') or second.get('error')})")

    cls = evidence["classification"]
    print(f"\n  VERDICT: {cls['verdict']}")
    if cls.get("scope"):
        print(f"  SCOPE  : {cls['scope']}")
    print(f"  REASON : {cls['reason']}")
    print("\n  discriminators:")
    for name, value in cls["discriminators"].items():
        print(f"    {name}: {value}")
    attribution = cls["attribution"]
    print(f"\n  ATTRIBUTION [{attribution['status']}]"
          + (f" layer={attribution['layer']}" if attribution.get("layer") else ""))
    print(f"    {attribution['statement']}")
    if attribution.get("blast_radius"):
        print(f"    blast radius: {attribution['blast_radius']}")
    if attribution.get("to_resolve"):
        print(f"    to resolve: {attribution['to_resolve']}")
    print("\n  NOT CLAIMED:")
    for item in cls["not_claimed"]:
        print(f"    - {item}")
    print(f"\n  wrote findings/Q2-metadata-table-rejection.json and {out_dir}/")
    return EXIT_OK


def cmd_v4_slice(args: argparse.Namespace) -> int:
    """V4-R03/R04/R05: the experimental vertical slice and its separate ledger."""
    ctx = StackContext(project=args.project, rest_url=args.rest_url)
    only = set(args.only.split(",")) if args.only else None
    ledger = v4_slice.run(
        ctx, jars_dir=args.jars_dir, repo=REPO,
        oldest=args.oldest, newest=args.newest, only=only,
    )

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "v4-experimental-ledger.json").write_text(
        json.dumps(ledger, indent=2, sort_keys=True, default=str) + "\n"
    )
    # The durable copy, kept beside the feature audit rather than inside a run dir.
    # Only a FULL run may replace it: a targeted rerun (--only) lives in its run dir,
    # so a partial ledger can never masquerade as the whole slice.
    if only is None:
        (REPO / "v4" / "V4-R05-experimental-ledger.json").write_text(
            json.dumps(ledger, indent=2, sort_keys=True, default=str) + "\n"
        )

    print("V4 experimental ledger (format 4, UNADOPTED draft format)")
    print(f"  pinned main: {ledger['pinned_main_release'] or 'NOT AVAILABLE'}")
    print(f"  cases: {ledger['total_cases']}  modes: {','.join(ledger['modes_covered'])}")
    print(f"  directions: {ledger['transition_directions_covered']}")
    for case in ledger["cases"]:
        mark = "PASS" if str(case["verdict"]).startswith("PASS") else (
            "BLKD" if str(case["verdict"]).startswith("BLOCKED") else (
                "INCO" if str(case["verdict"]).startswith("INCONCLUSIVE") else "FAIL"))
        print(f"  [{mark}] {case['case_id']}")
        print(f"         {case['verdict']}  ({case['cell']})")
        for name, assertion in (case["assertions"] or {}).items():
            if not assertion["passed"]:
                print(f"         FAIL {name}")
                print(f"              expected={assertion['expected']}")
                print(f"              actual  ={assertion['actual']}")
        for note in case.get("notes") or []:
            print(f"         note: {note}")
    print("\n  manifest encoding observations:")
    for obs in ledger["manifest_encoding_observations"]:
        print(f"    {obs['case_id']}: {obs.get('classification')} "
              f"predicted={obs.get('predicted')} observed={obs.get('observed')}")
    if ledger["observations_requiring_investigation"]:
        print(f"\n  {len(ledger['observations_requiring_investigation'])} observation(s) "
              "need investigation; none classified as a compatibility finding")
    for rec in ledger.get("commit_reconciliations") or []:
        print(f"  reconciled {rec['case_id']}::{rec['step']}: {rec['outcome']} "
              f"-> {rec['step_verdict']}")
    for probe in ledger.get("rest_contract_probes") or []:
        statuses = {k: v.get("http_status") for k, v in (probe.get("probes") or {}).items()}
        print(f"  REST probe server {probe['server']}: {statuses} "
              f"conform={probe.get('all_conform')} nothing_committed="
              f"{probe.get('nothing_committed')}")
    where = "v4/V4-R05-experimental-ledger.json and " if only is None else ""
    print(f"\n  wrote {where}{out_dir}/")
    print("  This ledger is NOT a pass and is kept separate from adopted V1-V3 results.")
    failures = [c for c in ledger["cases"] if str(c["verdict"]).startswith("FAIL")]
    return EXIT_VALIDATION if failures else EXIT_OK


def cmd_gate8(args: argparse.Namespace) -> int:
    """Phase 3 acceptance gate 8: physical state coverage."""
    ctx = StackContext(
        project=args.project, rest_url=args.rest_url,
        client_release=args.client, server_release=args.server,
    )
    evidence = physical.run(ctx, jars_dir=args.jars_dir, repo=REPO)

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "gate8-physical-state-coverage.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")

    print(f"gate 8 (physical state coverage) -- client {args.client} / server {args.server}")
    for case in evidence["cases"]:
        blocked = case["verdict"] == "BLOCKED_FIXTURE"
        mark = "BLKD" if blocked else ("PASS" if str(case["verdict"]).startswith("PASS") else "FAIL")
        print(f"  [{mark}] {case['key']:22} {case['verdict']:18} {case['representation']}")
        for name, assertion in case["assertions"].items():
            flag = "ok  " if assertion["passed"] else "FAIL"
            print(f"         {flag} {name}")
            if not assertion["passed"]:
                print(f"              expected={assertion['expected']}")
                print(f"              actual  ={assertion['actual']}")
        artifacts = case.get("artifacts") or {}
        if artifacts:
            print(f"         artifacts: data={len(artifacts.get('data_files') or [])}"
                  f" pos_deletes={len(artifacts.get('position_delete_files') or [])}"
                  f" deletion_vectors={len(artifacts.get('deletion_vector_files') or [])}")
        if blocked:
            print(f"         blocked: {case['reason']}")
    print(f"  representations proven: {evidence['representations_proven']}")
    print(f"  blocked capabilities:   {[b['key'] for b in evidence['blocked_capabilities']]}")
    print(f"  reserved IDs in inventory: {evidence['all_ids_in_inventory']}")
    print(f"  => gate 8: {'PASSED' if evidence['passed'] else 'NOT PASSED'}")
    print(f"  evidence: {out_path}")
    return EXIT_OK if evidence["passed"] else EXIT_BLOCKED


def cmd_gate9(args: argparse.Namespace) -> int:
    """Phase 3 acceptance gate 9: failure semantics."""
    ctx = StackContext(
        project=args.project, rest_url=args.rest_url,
        client_release=args.client, server_release=args.server,
    )
    evidence = failures.run(ctx, jars_dir=args.jars_dir, only=args.only)

    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "gate9-failure-semantics.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")

    print(f"gate 9 (failure semantics) -- client {args.client} / server {args.server}")
    for case in evidence["cases"]:
        ok = bool(case["assertions"]) and all(
            a["passed"] for a in case["assertions"].values()
        )
        print(f"  [{'PASS' if ok else 'FAIL'}] {case['key']:38} {case['verdict']}")
        for name, assertion in case["assertions"].items():
            flag = "ok  " if assertion["passed"] else "FAIL"
            print(f"         {flag} {name}")
            if not assertion["passed"]:
                print(f"              expected={assertion['expected']}")
                print(f"              actual  ={assertion['actual']}")
        detail = case.get("detail") or {}
        if detail.get("reconciliation"):
            r = detail["reconciliation"]
            print(f"         reconciled: {r['outcome']} -- {r['reason']}")
        if case.get("reason"):
            print(f"         reason: {case['reason']}")
    print(f"  => gate 9: {'PASSED' if evidence['passed'] else 'NOT PASSED'}")
    print(f"  evidence: {out_path}")
    return EXIT_OK if evidence["passed"] else EXIT_BLOCKED


def cmd_gate10(args: argparse.Namespace) -> int:
    """Phase 3 acceptance gate 10: capture a FAILING case, then replay it clean."""
    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "replay"
    out_dir.mkdir(parents=True, exist_ok=True)

    namespace, table = "gate10", "t"
    fq = f"{namespace}.{table}"
    setup_sql = [
        f"CREATE NAMESPACE IF NOT EXISTS {namespace}",
        f"DROP TABLE IF EXISTS {fq}",
        f"CREATE TABLE {fq} (id INT NOT NULL, p STRING, v INT, note STRING) "
        f"USING iceberg TBLPROPERTIES ('format-version'='{args.format}')",
        f"INSERT INTO {fq} SELECT /*+ COALESCE(1) */ * FROM VALUES "
        f"(1, 'a', 10, 'x'), (2, 'a', 20, NULL) AS v(id, p, v, note)",
    ]
    plan_sql = [f"INSERT INTO {fq} VALUES (3, 'b', 30, 'replayed')"]
    # Deliberately WRONG by one value, so the case fails for a precise reason and a
    # reproduction has something specific to reproduce.
    expected_rows = [
        {"id": 1, "note": "x", "p": "a", "v": 11},
        {"id": 2, "note": None, "p": "a", "v": 20},
        {"id": 3, "note": "replayed", "p": "b", "v": 30},
    ]

    manifest = replay_runner.build_manifest(
        repo=REPO,
        case_id=args.case_id,
        candidate_id=f"GATE10.{args.case_id}",
        client=args.client, server=args.server, table_format=args.format,
        namespace=namespace, table=table,
        setup_sql=setup_sql, plan_sql=plan_sql, expected_rows=expected_rows,
        original_verdict="FAIL_CORRECTNESS",
        failing_assertion="oracle_comparison (v=11 expected, v=10 actual)",
        note="Deliberately failing case: reproducing a pass is weak evidence.",
    )
    manifest_path = out_dir / f"{args.case_id}.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    print(f"wrote reproduction manifest: {manifest_path}")

    result = replay_runner.replay(
        manifest_path, repo=REPO, project=args.project, jars_dir=args.jars_dir
    )
    (out_dir / f"{args.case_id}-replay-result.json").write_text(
        json.dumps(result.as_dict(), indent=2, sort_keys=True, default=str) + "\n"
    )

    print(f"replay in isolated project '{args.project}'")
    for name, check in result.checks.items():
        flag = "ok  " if check.get("passed") else "FAIL"
        print(f"  {flag} {name}")
        if not check.get("passed"):
            print(f"       expected={check.get('expected')}")
            print(f"       actual  ={check.get('actual')}")
    print(f"  original verdict : {manifest['original_verdict']}")
    print(f"  replayed verdict : {result.verdict}")
    print(f"  => gate 10 replay: {'REPRODUCED' if result.matched_original else 'NOT REPRODUCED'}")
    print(f"  evidence: {out_dir}")
    return EXIT_OK if result.matched_original else EXIT_BLOCKED


def cmd_extensibility(args: argparse.Namespace) -> int:
    """Synthetic future-format extensibility test (no containers required)."""
    evidence = extensibility.run(REPO)
    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "extensibility-synthetic-format.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")

    print(f"synthetic future-format extensibility (format {evidence['synthetic_format_id']})")
    for name in ("registry_entry_parsed", "unknown_capability_stays_blocked",
                 "planned_with_mock_capability", "fixture_builder_and_validator",
                 "adopted_denominators_unchanged", "reported_in_experimental_lane",
                 "core_unmodified"):
        check = evidence[name]
        print(f"  [{'PASS' if check['passed'] else 'FAIL'}] {name}")
    print(f"  lanes: {evidence['reported_in_experimental_lane']['lanes']}")
    print(f"  adopted denominators: {evidence['adopted_denominators_unchanged']['by_format']}")
    print(f"  => extensibility: {'PASSED' if evidence['passed'] else 'NOT PASSED'}")
    print(f"  scope: {evidence['scope_limit']}")
    print(f"  evidence: {out_path}")
    return EXIT_OK if evidence["passed"] else EXIT_BLOCKED


def cmd_report(args: argparse.Namespace) -> int:
    """Aggregated coverage and compatibility report (handover section 5)."""
    report = matrix_report.build(REPO)
    out_dir = args.output or (REPO / "reports")
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "report.json").write_text(
        json.dumps(report, indent=2, sort_keys=True, default=str) + "\n")
    (out_dir / "report.md").write_text(matrix_report.render_markdown(report))
    (out_dir / "results.csv").write_text(matrix_report.render_csv(report))

    populations = report["populations"]
    print("coverage and compatibility report")
    print(f"  planned obligations : {populations['planned_obligations']}")
    print(f"  executable cases    : {populations['executable_cases']}")
    print(f"  executed cases      : {populations['executed_cases']}")
    print("  buckets:")
    for bucket in matrix_report.BUCKET_ORDER:
        count = report["buckets_overall"][bucket]
        if count:
            print(f"    {bucket:24} {count}")
    print("  lanes:")
    for lane, counts in report["by_lane"].items():
        total = sum(counts.values())
        good = counts[matrix_report.PASS] + counts[matrix_report.EXPECTED_REJECTION]
        print(f"    {lane:26} {good}/{total} pass-or-expected-rejection")
    print(f"  wrote {out_dir}/report.md, report.json, results.csv")
    return EXIT_OK


def cmd_rest_contract(args: argparse.Namespace) -> int:
    """REST.BAD_REQUEST_IS_400 on adopted formats V1-V3 (Phase 4 open item O2)."""
    from .runner import rest_contract_adopted

    ctx = StackContext(
        project=args.project, rest_url=args.rest_url,
        client_release=args.client, server_release=args.server,
    )
    formats = tuple(int(f) for f in args.formats.split(","))
    evidence = rest_contract_adopted.run(
        ctx, jars_dir=args.jars_dir, client=args.client, formats=formats,
    )
    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"rest-contract-adopted_server-{args.server}.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")
    print(f"REST.BAD_REQUEST_IS_400 -- server {args.server}, formats {list(formats)}")
    for case in evidence["cases"]:
        print(f"  [{case['verdict']:24}] {case['key']:40} HTTP {case.get('http_status')}"
              f"  committed={((case.get('reconciliation') or {}).get('outcome'))}")
    print(f"  evidence: {out_path}")
    graded = [c["verdict"] for c in evidence["cases"]]
    return EXIT_BLOCKED if any(v.startswith(("BLOCKED", "INCONCLUSIVE")) for v in graded) else EXIT_OK


def cmd_controls(args: argparse.Namespace) -> int:
    """Required same-version restart controls (TPL.CLIENT-RESTART / TPL.SERVER-RESTART)."""
    ctx = StackContext(
        project=args.project, rest_url=args.rest_url,
        client_release=args.client, server_release=args.server,
    )
    evidence = controls.run(ctx, jars_dir=args.jars_dir, table_format=args.format)
    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "gates"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "controls-restart.json"
    out_path.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")

    print("required restart controls")
    for control in evidence["controls"]:
        ok = all(a["passed"] for a in control["assertions"].values()) if control.get("assertions") else False
        print(f"  [{'PASS' if ok else 'FAIL'}] {control['control']}  {control.get('verdict')}")
        for name, assertion in (control.get("assertions") or {}).items():
            flag = "ok  " if assertion["passed"] else "FAIL"
            print(f"         {flag} {name}")
            if not assertion["passed"]:
                print(f"              expected={assertion['expected']}")
                print(f"              actual  ={assertion['actual']}")
        print(f"         application ids: {control.get('first_application_id')} -> {control.get('second_application_id')}")
        if control.get("reason"):
            print(f"         reason: {control['reason']}")
    linked = evidence["linked_server_restart_control"]
    print(f"  linked {linked['template']}: {linked['where']}")
    print(f"  => controls: {'PASSED' if evidence['passed'] else 'NOT PASSED'}")
    print(f"  evidence: {out_path}")
    return EXIT_OK if evidence["passed"] else EXIT_BLOCKED


ATOMIC_SUMMARY = REPO / "reports" / "atomic_suite.json"
DYNAMIC_SUMMARY = REPO / "reports" / "dynamic_suite.json"


def _atomic_context(args: argparse.Namespace):
    from .planner import atomic_suite

    inputs = planner.load_inputs(REPO)
    return atomic_suite, atomic_suite.build_context(
        REPO, inputs, atomic_suite.Settings(capability_policy=args.capability_policy))


def _measured_operations() -> set[str]:
    measured = set()
    for path in sorted((REPO / "spec" / "capability").glob("*.json")):
        for entry in json.loads(path.read_text()).get("entries") or []:
            if (entry.get("evidence") or {}).get("basis") == "measured":
                measured.add(entry["key"]["operation_id"])
    return measured


#: Keys of the committed summary that `atomic-suite verify` compares. The generator
#: block also records the spec revision at generation time, which a later freeze of an
#: unrelated spec file changes without changing a single obligation.
ATOMIC_COMPARED = ("sha256", "lines", "summary", "census", "bindings")


def cmd_atomic_suite(args: argparse.Namespace) -> int:
    """Phase 4 Step 5 (P4-03): generate, verify, select or run the Atomic suite."""
    atomic_suite, ctx = _atomic_context(args)
    if args.action == "generate":
        run_id = args.run_id or _run_id()
        out_dir = REPO / "artifacts" / run_id / "atomic"
        manifest = args.output or out_dir / "atomic-manifest.jsonl"
        freeze_path = REPO / "spec" / "reconciliation" / "spec-freeze.json"
        freeze = json.loads(freeze_path.read_text()) if freeze_path.exists() else {}
        freeze = {"revision": freeze.get("revision"), "sha256": freeze.get("spec_sha256")}
        summary = atomic_suite.write_manifest(ctx, manifest, spec_freeze=freeze)
        summary["generator"]["regenerate"] = (
            "iceberg-compat atomic-suite generate --capability-policy "
            f"{args.capability_policy}")
        (manifest.parent / "atomic-summary.json").write_text(
            json.dumps(summary, indent=2, sort_keys=True) + "\n")
        if args.write_summary:
            ATOMIC_SUMMARY.parent.mkdir(parents=True, exist_ok=True)
            ATOMIC_SUMMARY.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
        s = summary["summary"]
        print("atomic suite (planning only; nothing executed)")
        print(f"  obligations {summary['lines']}  sha256 {summary['sha256']}")
        for lane, counts in s["by_lane"].items():
            print(f"  {lane:18} total {counts['total']:6}  admitted {counts['admitted']:6}  "
                  f"{counts['by_status']}")
        print(f"  by_initial_format {s['by_initial_format']}")
        print(f"  operations registered {s['operations_registered']}, admitted in the "
              f"adopted lane {s['operations_admitted_in_adopted_lane']}")
        print(f"  wrote {manifest}")
        if args.write_summary:
            print(f"  wrote {ATOMIC_SUMMARY}")
        return EXIT_OK

    if args.action == "export":
        from .planner import export as plan_export

        run_id = args.run_id or _run_id()
        path = args.output or REPO / "artifacts" / run_id / "atomic" / "atomic-export.jsonl"
        refs = atomic_suite.export_refs(REPO)
        wanted = set(args.candidate_id or ())
        counts: dict = {}

        def records():
            for record in atomic_suite.iter_obligations(ctx):
                if wanted and record["candidate_id"] not in wanted:
                    continue
                if args.lane and record["lane"] not in args.lane:
                    continue
                out = atomic_suite.export_record(ctx, record, refs)
                kind = ("executable" if out["executable"] else
                        "specified_blocked" if out["test"] else "no_test")
                counts[kind] = counts.get(kind, 0) + 1
                yield out
        digest, lines = plan_export.write(records(), path)
        print(f"  exported {lines} atomic records sha256 {digest} -> {path}")
        print(f"  {counts}")
        return EXIT_OK

    if args.action == "revalidate":
        from .planner import revalidate

        if args.manifest is None:
            print("--manifest (the registered atomic manifest) is required", file=sys.stderr)
            return EXIT_USAGE
        result = revalidate.diff(atomic_suite.read_manifest(args.manifest),
                                 atomic_suite.iter_obligations(ctx))
        print(json.dumps(result, indent=2, sort_keys=True))
        return EXIT_OK if result["same_candidate_set"] else EXIT_VALIDATION

    if args.action == "verify":
        committed = json.loads((args.summary or ATOMIC_SUMMARY).read_text())
        digest, lines = atomic_suite.checksum(ctx)
        ok = digest == committed["sha256"] and lines == committed["lines"]
        print(f"  regenerated {lines} obligations sha256 {digest}")
        print(f"  committed   {committed['lines']} obligations sha256 {committed['sha256']}")
        print(f"  => {'IDENTICAL' if ok else 'DIFFERS: regenerate the summary'}")
        return EXIT_OK if ok else EXIT_VALIDATION

    records = list(atomic_suite.read_manifest(args.manifest))
    if args.action == "select" or args.representative:
        clients = tuple(args.client) if args.client else ("1.12.0", "1.10.1")
        selected = atomic_suite.representative_selection(
            records, seed=args.seed, server=args.server, clients=clients,
            formats=tuple(args.formats), measured_ops=_measured_operations())
    else:
        wanted = set(args.case_id or ())
        selected = [r for r in records if r["case_id"] in wanted]
        missing = wanted - {r["case_id"] for r in selected}
        if missing:
            print(f"not in the manifest (or not admitted): {sorted(missing)}", file=sys.stderr)
            return EXIT_USAGE
    if args.action == "select":
        for r in selected:
            fmt = "N/A" if r["initial_format"] is None else f"V{r['initial_format']}"
            print(f"{r['case_id']}  {r['client']} x {r['server']} {fmt:3} "
                  f"{r['operation_id']} {r['binding']}  [{r['status']}]")
        return EXIT_OK

    from .runner import atomic_run

    wrong = [r["case_id"] for r in selected if r["server"] != args.server]
    if wrong:
        print(f"cases for another server release than the stack's {args.server}: {wrong}",
              file=sys.stderr)
        return EXIT_USAGE
    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "execution"
    payloads = atomic_run.run_records(
        REPO, selected, project=args.project, rest_url=args.rest_url,
        jars_dir=args.jars_dir, out_dir=out_dir, capability_policy=args.capability_policy,
        mutate=args.mutate)
    (out_dir.parent / "atomic-run.json").write_text(json.dumps({
        "manifest": str(args.manifest), "selection_seed": args.seed,
        "representative": bool(args.representative), "mutation_test": bool(args.mutate),
        "cases": [{"case_id": p["case_id"], "operation": p["workload"],
                   "client": p["client"], "server": p["server"],
                   "initial_format": p["manifest_record"]["initial_format"],
                   "planned_status": p["manifest_record"]["status"],
                   "verdict": p["verdict"]} for p in payloads],
    }, indent=2, sort_keys=True) + "\n")
    print(f"\nevidence: {out_dir}")
    if args.mutate:
        detected = [p for p in payloads if p["verdict"] == executor.FAIL_CORRECTNESS]
        print(f"mutation test: {len(detected)}/{len(payloads)} cases detected the wrong expectation")
        return EXIT_OK if detected else EXIT_VALIDATION
    return EXIT_OK


def cmd_stateful_suite(args: argparse.Namespace) -> int:
    """Phase 4 Step 6: select / revalidate / export / run Stateful-suite tests."""
    from .planner import revalidate as reval
    from .planner import stateful_suite as S

    records = list(S.read_manifest(args.manifest))
    ctx = S.build_context(REPO, planner.load_inputs(REPO), pools=False)
    if args.action == "select":
        for r in S.representative_selection(records, client=args.client, server=args.server):
            print(f"{r['candidate_id']}  V{r['initial_format']} {r['root_fixture']:16} "
                  f"[{r['status']}] {r['stratum']}: "
                  f"{' -> '.join(a['operation_id'] for a in r['actions'])}")
        return EXIT_OK
    if args.action == "revalidate":
        fresh = [S.revalidate_record(ctx, r) for r in records]
        result = reval.diff(records, fresh)
        print(json.dumps(result, indent=2, sort_keys=True))
        if args.output:
            args.output.write_text("".join(canonical_json(r) + "\n" for r in fresh))
        return EXIT_OK if result["same_candidate_set"] else EXIT_VALIDATION
    if args.action == "export":
        from .planner import atomic_suite as _atomic
        from .planner import export as plan_export

        out = args.output or args.manifest.with_name("stateful-export.jsonl")
        refs = _atomic.export_refs(REPO)
        digest, lines = plan_export.write(
            (S.export_record(ctx, r, refs) for r in records
             if not args.lane or r["lane"] in args.lane), out)
        print(f"exported {lines} records sha256 {digest} -> {out}")
        return EXIT_OK
    from .runner import stateful_run

    wanted = set(args.candidate_id or ())
    selected = [S.revalidate_record(ctx, r) for r in records if r["candidate_id"] in wanted]
    missing = wanted - {r["candidate_id"] for r in selected}
    if missing:
        print(f"not in the manifest: {sorted(missing)}", file=sys.stderr)
        return EXIT_USAGE
    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "execution"
    from .runner import sql_pool

    with sql_pool.pooled(args.session_pool):
        payloads = stateful_run.run_records(
            REPO, ctx, selected, project=args.project, rest_url=args.rest_url,
            jars_dir=args.jars_dir, out_dir=out_dir, mutate=args.mutate)
    print(f"\nevidence: {out_dir}")
    if args.mutate:
        detected = [p for p in payloads if p["verdict"] == executor.FAIL_CORRECTNESS]
        print(f"mutation test: {len(detected)}/{len(payloads)} detected")
    return EXIT_OK


def cmd_dynamic_suite(args: argparse.Namespace) -> int:
    """Phase 4 Step 7: generate / verify / select / export / revalidate / run."""
    from .planner import dynamic_suite as D
    from .planner import revalidate as reval

    out = args.dir
    if args.action == "generate":
        index = D.generate(REPO, out, stateful_manifest=args.stateful_manifest,
                           workers=args.workers)
        if args.write_summary:
            DYNAMIC_SUMMARY.write_text(json.dumps(D.committed_summary(index), indent=1,
                                                  sort_keys=True) + "\n")
        s = index["summary"]
        print(f"generated {index['lines']} dynamic candidates sha256 {index['sha256'][:16]} "
              f"in {index['measurement']['generation_s']}s; admitted {s['admitted']}, "
              f"pending atomic evidence {s['pending_atomic_evidence']}, "
              f"blocked {s['blocked_other']}")
        return EXIT_OK
    if args.action == "verify":
        committed = json.loads(DYNAMIC_SUMMARY.read_text())
        index = json.loads((out / "index.json").read_text())
        same = D.committed_summary(index) == committed
        print("dynamic suite matches reports/dynamic_suite.json" if same else
              "dynamic suite DIFFERS from reports/dynamic_suite.json")
        return EXIT_OK if same else EXIT_VALIDATION
    workloads = D.read_workloads(out)
    ctx = D.build_context(REPO, planner.load_inputs(REPO))
    wanted = set(args.candidate_id or ())
    if args.action == "select":
        pairs = set(D.REPRESENTATIVE_PAIRS)
        records = [r for r in D.iter_manifest(out) if (r["client"], r["server"]) in pairs]
        from .planner import export as plan_export

        registered = frozenset(plan_export.rejection_index(REPO))
        for r in D.representative_selection(records, workloads, registered=registered):
            print(f"{r['candidate_id']}  {r['client']} x {r['server']} V{r['initial_format']} "
                  f"{r['kind']}/{r['session_mode']} [{r['status']}] {'+'.join(r['strata'])}: "
                  f"{' '.join(r['path'])} @{r['placements']}")
        return EXIT_OK
    records = [r for r in D.iter_manifest(out) if not wanted or r["candidate_id"] in wanted]
    if wanted and len(records) != len(wanted):
        print(f"not in the manifest: {sorted(wanted - {r['candidate_id'] for r in records})}",
              file=sys.stderr)
        return EXIT_USAGE
    if args.action == "export":
        from .planner import export as plan_export

        refs = D.export_refs(REPO, out)
        path = args.output or out / "dynamic-export.jsonl"
        digest, lines = plan_export.write(
            (D.export_record(ctx, r, workloads, refs) for r in records
             if not args.lane or r["lane"] in args.lane), path)
        print(f"exported {lines} records sha256 {digest} -> {path}")
        return EXIT_OK
    if args.action == "revalidate":
        fresh = [D.revalidate_record(ctx, r, workloads) for r in records]
        result = reval.diff(records, fresh)
        print(json.dumps(result, indent=2, sort_keys=True))
        if args.output:
            args.output.write_text("".join(canonical_json(r) + "\n" for r in fresh))
        return EXIT_OK if result["same_candidate_set"] else EXIT_VALIDATION
    from .runner import dynamic_run

    if not wanted:
        print("run needs --candidate-id (the complete suite is never run here)",
              file=sys.stderr)
        return EXIT_USAGE
    selected = [D.revalidate_record(ctx, r, workloads) for r in records]
    run_id = args.run_id or _run_id()
    out_dir = REPO / "artifacts" / run_id / "execution"
    from .runner import sql_pool

    with sql_pool.pooled(args.session_pool) as pool:
        payloads = dynamic_run.run_records(
            REPO, ctx, selected, workloads, project=args.project, rest_url=args.rest_url,
            jars_dir=args.jars_dir, out_dir=out_dir, mutate=args.mutate)
    if pool is not None:
        print(f"pooled applications: {pool.started} started for {pool.calls} calls")
    print(f"\nevidence: {out_dir}")
    if args.mutate:
        detected = [p for p in payloads if p["verdict"] == executor.FAIL_CORRECTNESS]
        print(f"mutation test: {len(detected)}/{len(payloads)} detected")
    return EXIT_OK


PHASE45_REPORTS = REPO / "reports" / "phase45"
PHASE45_FROZEN = REPO / "artifacts" / "phase45" / "frozen"


def cmd_bench(args: argparse.Namespace) -> int:
    """Phase 4.5 (P01..): benchmark selection, census and measured runs.

    Engineering measurement only: no result of this command is a compatibility claim.
    """
    from .planner import benchmark as B

    frozen = B.FrozenSuite(args.frozen)
    if args.action == "select":
        sel = B.select(frozen, seed=args.seed)
        path = args.output or PHASE45_REPORTS / "benchmark_selection.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(sel, indent=1, sort_keys=True) + "\n")
        print(f"selected {sel['total']} cases {sel['counts']} seed {sel['seed']!r} -> {path}")
        for s in sel["strata"]:
            if s["state"] != "OK":
                print(f"  {s['state']:7} {s['stratum']} ({s['selected']}/{s['quota']}, "
                      f"{s['admitted_in_stratum']} admitted)")
        return EXIT_OK
    if args.action == "census":
        out = B.census(frozen)
        path = args.output or PHASE45_REPORTS / "admitted_census.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
        for suite, s in out["suites"].items():
            print(f"  {suite:8} obligations {s['obligations']:8}  admitted {s['admitted']:6}")
        print(f"  admitted total {out['admitted_total']} -> {path}")
        return EXIT_OK
    if args.action == "plan-budget":
        from .planner import budget_selection as BS

        universe = BS.build(frozen)
        plan = BS.select(universe, args.budget)
        stage1 = BS.bench_cases(frozen, plan["chosen"])
        inputs = B.fingerprints(frozen)
        plan.update(version=BS.VERSION, inputs=inputs, eta=BS.eta(plan["chosen"], plan["reserve"]),
                    candidates=dict(sorted(("/".join(k), v) for k, v in universe.counts.items())),
                    composition=dict(collections.Counter(
                        c["suite"] + ("" if c["suite"] == "atomic" else f"/{c['lane']}")
                        for c in plan["chosen"])))
        plan.pop("covered_goal_ids")
        out = PHASE45_REPORTS / f"selection_b{args.budget}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(plan, indent=1, sort_keys=True) + "\n")
        s1 = PHASE45_REPORTS / f"selection_b{args.budget}_stage1.json"
        s1.write_text(json.dumps({"selection_version": BS.VERSION, "seed": f"budget-{args.budget}",
                                  "inputs": inputs, "stage": 1, "cases": stage1},
                                 indent=1, sort_keys=True) + "\n")
        print(f"budget {args.budget}: used {plan['used']} of cap {plan['cap']} "
              f"(+{plan['reserve']} reserve); mandatory reached after "
              f"{plan['mandatory_reached_after']}")
        print(f"  composition {plan['composition']}")
        print(f"  coverage {plan['coverage']}")
        print(f"  ETA {plan['eta']}")
        print(f"  uncovered T1 {len(plan['uncovered']['T1'])}: {plan['uncovered']['T1'][:20]}")
        print(f"  wrote {out} and {s1} ({len(stage1)} stage-1 atomic cases)")
        return EXIT_OK
    if args.action == "plan-continue":
        from .planner import budget_selection as BS
        from .runner import checkpoint

        artifacts = Path(args.stage1_artifacts) if args.stage1_artifacts else REPO / "artifacts"
        executed, terminal = 0, set()
        for run in args.prior_run or ():
            store = checkpoint.Store(artifacts / run / "run.db")
            executed += len(store.attempts())  # every attempt spent budget
            terminal |= {r["case_id"] for r in store.terminal_records()}
            store.close()
        cells, candidates = set(), set()
        for r in B._jsonl(frozen.atomic):
            if r.get("case_id") in terminal:
                cells.add((r["operation_id"], r["client"], r["server"], r["initial_format"]))
                candidates.add(r["case_id"])
        for r in B._jsonl(frozen.stateful):
            if r.get("case_id") in terminal:
                candidates.add(r["candidate_id"])
        for r in B.iter_dynamic(frozen.dynamic_dir):
            if r.get("case_id") in terminal:
                candidates.add(r["candidate_id"])
        plan = BS.continue_plan(frozen, args.budget, executed=executed, measured_cells=cells,
                                executed_candidates=candidates)
        stage1 = BS.bench_cases(frozen, plan["chosen"])
        inputs = B.fingerprints(frozen)
        plan.pop("covered_goal_ids")
        plan.update(version=BS.VERSION, inputs=inputs, prior_runs=args.prior_run,
                    eta=BS.eta(plan["chosen"], plan["reserve"]))
        (PHASE45_REPORTS / f"selection_b{args.budget}.json").write_text(
            json.dumps(plan, indent=1, sort_keys=True) + "\n")
        (PHASE45_REPORTS / f"selection_b{args.budget}_stage1.json").write_text(json.dumps(
            {"selection_version": BS.VERSION, "seed": f"budget-{args.budget}", "inputs": inputs,
             "stage": 1, "cases": stage1}, indent=1, sort_keys=True) + "\n")
        print(f"budget {args.budget}: {executed} already executed; new {plan['used']} within cap "
              f"{plan['cap']}; {len(stage1)} new stage-1 atomic cases; coverage "
              f"{plan['coverage']}; ETA {plan['eta']}")
        return EXIT_OK
    if args.action == "plan-stage2":
        from .planner import budget_selection as BS
        from .runner import checkpoint

        artifacts = Path(args.stage1_artifacts) if args.stage1_artifacts else REPO / "artifacts"
        # Phase 4.5 A-45-12: stage 1 may span several runs (a stopped run, its
        # continuation, reruns): --prior-run adds them. Every attempt spent budget.
        terminal: set[str] = set()
        executed = 0
        for run_id in [args.stage1_run, *(args.prior_run or ())]:
            store = checkpoint.Store(artifacts / run_id / "run.db")
            terminal |= {r["case_id"] for r in store.terminal_records()}
            executed += len(store.attempts())
            store.close()
        # Every executed atomic cell is measured and every executed Stateful/Dynamic
        # candidate is covered and never re-picked, whichever tier ran it (1,000 -> 3,000).
        cells, candidates = set(), set()
        for r in B._jsonl(frozen.atomic):
            if r.get("case_id") in terminal:
                cells.add((r["operation_id"], r["client"], r["server"], r["initial_format"]))
        for r in B._jsonl(frozen.stateful):
            if r.get("case_id") in terminal:
                candidates.add(r["candidate_id"])
        for r in B.iter_dynamic(frozen.dynamic_dir):
            if r.get("case_id") in terminal:
                candidates.add(r["candidate_id"])
        plan = BS.stage2(frozen, cells, executed, args.budget, candidates)
        picks = [c for c in plan["chosen"] if c["role"] == "pick"]
        cases = BS.bench_cases_multi(frozen, picks)
        inputs = B.fingerprints(frozen)
        plan.pop("covered_goal_ids")
        plan.update(version=BS.VERSION, inputs=inputs,
                    stage1_run=[args.stage1_run, *(args.prior_run or ())],
                    stage1_terminal=len(terminal),
                    eta=BS.eta(plan["chosen"], plan["investigation_reserve"]))
        (PHASE45_REPORTS / f"selection_b{args.budget}_stage2_plan.json").write_text(
            json.dumps(plan, indent=1, sort_keys=True) + "\n")
        (PHASE45_REPORTS / f"selection_b{args.budget}_stage2.json").write_text(json.dumps(
            {"selection_version": BS.VERSION, "seed": f"budget-{args.budget}-stage2",
             "inputs": inputs, "stage": 2, "cases": cases}, indent=1, sort_keys=True) + "\n")
        print(f"stage 2: {len(cases)} admitted picks within cap {plan['cap']} "
              f"(stage 1 executed {executed}, terminal {len(terminal)}); coverage "
              f"{plan['coverage']}; uncovered T1 {len(plan['uncovered']['T1'])}")
        return EXIT_OK
    from .runner import bench

    if args.action == "diff":
        artifacts = Path(args.stage1_artifacts) if args.stage1_artifacts else REPO / "artifacts"
        result = bench.differential(artifacts / args.prior_run[0], artifacts / args.prior_run[1])
        out = PHASE45_REPORTS / f"differential_{args.prior_run[0]}__{args.prior_run[1]}.json"
        out.write_text(json.dumps(result, indent=1, sort_keys=True, default=str) + "\n")
        print(f"compared {result['compared']}, identical {result['identical']}, divergent "
              f"{len(result['divergent'])} -> {out}")
        for r in result["divergent"]:
            print(f"  {r['case_id']}: {r.get('reason') or r['diffs'][:3]}")
        return EXIT_OK if not result["divergent"] else EXIT_VALIDATION
    if args.action == "progress":
        artifacts = Path(args.stage1_artifacts) if args.stage1_artifacts else REPO / "artifacts"
        print(json.dumps(bench.progress(artifacts / args.run_id), indent=1, sort_keys=True))
        return EXIT_OK
    if args.action == "env":
        print(json.dumps(bench.environment(REPO, args.project), indent=1, sort_keys=True))
        return EXIT_OK
    # run
    selection = json.loads(args.selection.read_text())
    inputs = B.fingerprints(frozen)
    if inputs != selection["inputs"]:
        print(f"REFUSED: the frozen manifests differ from the selection's inputs\n"
              f"  frozen    {inputs}\n  selection {selection['inputs']}", file=sys.stderr)
        return EXIT_VALIDATION
    records = B.selected_records(frozen, selection)
    run_id = args.run_id or f"bench-{_run_id()}"
    out_dir = REPO / "artifacts" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    env = bench.environment(REPO, args.project)
    env_name = f"environment.w{args.worker_index}.json"
    # A resumed run keeps the first invocation's environment record beside the new one.
    if (out_dir / env_name).exists():
        n = len(list(out_dir.glob(f"environment.w{args.worker_index}*.json")))
        (out_dir / env_name).rename(out_dir / f"environment.w{args.worker_index}.{n}.json")
    if args.calibrate:
        env["jvm_start_calibration"] = bench.calibrate_jvm_start(
            f"{args.project}-spark", args.jars_dir, sorted({c["client"] for c in
                                                             selection["cases"]}))
    policy = bench.Policy(name=args.policy, session_pool=args.session_pool, order=args.order,
                          workers=args.workers, pool_max_apps=args.pool_max_apps)
    (out_dir / env_name).write_text(json.dumps(env, indent=1, sort_keys=True) + "\n")
    summary = bench.run_selection(
        REPO, selection, records, policy=policy, project=args.project,
        rest_url=args.rest_url, jars_dir=args.jars_dir, out_dir=out_dir,
        dynamic_dir=frozen.dynamic_dir, label=args.label, repeat=args.repeat,
        limit=args.limit, only_suites=set(args.suite) if args.suite else None,
        recover=args.recover, worker_index=args.worker_index, workers=args.workers,
        echo=lambda *a: print(*a, flush=True))
    summary.update(run_id=run_id, selection=str(args.selection),
                   selection_seed=selection["seed"], inputs=inputs)
    (out_dir / f"batch.w{args.worker_index}.json").write_text(
        json.dumps(summary, indent=1, sort_keys=True) + "\n")
    print(json.dumps(summary, indent=1, sort_keys=True))
    return EXIT_OK if not summary["driver_errors"] else EXIT_VALIDATION


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="iceberg-compat", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    validate = sub.add_parser("validate-spec", help="validate the research package and spec/ copies")
    validate.add_argument("--spec", type=Path, default=REPO / "spec")
    validate.set_defaults(func=cmd_validate_spec)

    resolve = sub.add_parser("resolve", help="resolve release pins to exact artifacts")
    resolve.add_argument("--spec", type=Path, default=REPO / "spec")
    resolve.add_argument(
        "--infra-pins", type=Path, default=REPO / "infra" / "infrastructure-pins.json"
    )
    resolve.add_argument("--platform", default="linux/amd64")
    resolve.add_argument(
        "--built-images",
        type=Path,
        default=REPO / "infra" / "server" / "built-images.json",
        help="locally built server images; these take precedence over published ones",
    )
    resolve.add_argument("--output", type=Path, default=REPO / "resolved-lock.json")
    resolve.add_argument("--run-id", default=None)
    resolve.add_argument("--v4-commit", default=None, help="frozen apache/iceberg main commit")
    resolve.add_argument("--v4-spec-commit", default=None, help="frozen draft spec revision")
    resolve.set_defaults(func=cmd_resolve)

    fetch = sub.add_parser("fetch-jars", help="download and verify Iceberg client jars")
    fetch.add_argument("--lock", type=Path, default=REPO / "resolved-lock.json")
    fetch.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    fetch.add_argument("releases", nargs="*", help="default: every RESOLVED client release")
    fetch.set_defaults(func=cmd_fetch_jars)

    prov = sub.add_parser(
        "provenance",
        help="audit whether every dependency can be rebuilt from committed state",
    )
    prov.add_argument("--run-id", default=None)
    prov.set_defaults(func=cmd_provenance)

    render = sub.add_parser("render-env", help="generate infra/compose/.env from the lockfile")
    render.add_argument("--lock", type=Path, default=REPO / "resolved-lock.json")
    render.add_argument("--client", required=True)
    render.add_argument("--server", required=True)
    render.add_argument("--project", default="icebergcompat")
    render.add_argument("--rest-port", default="8181")
    render.add_argument(
        "--server-b",
        default=None,
        help="second catalog server release for the `control` Compose profile, "
             "sharing this stack's Postgres and warehouse (default: --server)",
    )
    render.add_argument(
        "--platform",
        default=None,
        help="override the lockfile platform; for architecture CONTROL lanes only",
    )
    render.add_argument(
        "--server-image",
        default=None,
        help="use this catalog server image instead of the attested axis pin; for "
             "control lanes only, and recorded as such in the generated file",
    )
    render.add_argument("--rest-b-port", default="8182")
    render.add_argument("--control-catalog-port", default="8183")
    render.add_argument(
        "--output", type=Path, default=REPO / "infra" / "compose" / ".env"
    )
    render.set_defaults(func=cmd_render_env)

    doctor = sub.add_parser("doctor", help="attest a running client x server combination")
    doctor.add_argument("--client", required=True)
    doctor.add_argument("--server", required=True)
    doctor.add_argument("--server-image", default=None)
    doctor.add_argument("--project", default="icebergcompat")
    doctor.add_argument("--rest-url", default="http://localhost:8181")
    doctor.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    doctor.add_argument("--format", type=int, default=2, help="initial table format version")
    doctor.add_argument("--run-id", default=None)
    doctor.set_defaults(func=cmd_doctor)

    gate3 = sub.add_parser("gate3", help="run Phase 3 acceptance gate 3 (persistence)")
    gate3.add_argument("--client", required=True)
    gate3.add_argument("--server", required=True)
    gate3.add_argument("--project", default="icebergcompat")
    gate3.add_argument("--rest-url", default="http://localhost:8181")
    gate3.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    gate3.add_argument("--format", type=int, default=2)
    gate3.add_argument("--run-id", default=None)
    gate3.add_argument(
        "--skip-negative-control",
        action="store_true",
        help="skip the empty-volume control; the gate then cannot pass",
    )
    gate3.set_defaults(func=cmd_gate3)

    plan_cmd = sub.add_parser("plan", help="generate obligations and plans")
    plan_cmd.add_argument("--run-id", default=None)
    plan_cmd.add_argument("--output", type=Path, default=None, help="plan JSONL")
    plan_cmd.add_argument("--max-operations", type=int, default=4)
    plan_cmd.add_argument("--max-transitions", type=int, default=2)
    plan_cmd.add_argument("--max-workloads", type=int, default=4)
    plan_cmd.add_argument("--execution-subset", type=int, default=2)
    plan_cmd.add_argument(
        "--full-atomic", action="store_true",
        help="materialise atomic obligations for the entire inventory (Phase 4 scale)",
    )
    plan_cmd.add_argument(
        "--capability-policy", choices=sorted(capability_files.POLICIES),
        default=capability_files.DEFAULT_POLICY,
        help="capability admission policy (D11): 'observe' (default during Phase 4 "
             "Step 4: adapter claims may admit) or 'measured' (stateful/dynamic need a "
             "measured spec/capability entry; the policy from Step 5)",
    )
    plan_cmd.add_argument(
        "--export", type=Path, default=None,
        help="D20: also write every stateful/dynamic plan as a fully specified, "
             "standalone test record (planner/export.py)")
    plan_cmd.set_defaults(func=cmd_plan)

    reval = sub.add_parser(
        "revalidate",
        help="D20: re-decide execution admission of a registered plan suite under "
             "current capability evidence (same generator settings)")
    reval.add_argument("--registered", type=Path, required=True,
                       help="the registered plan JSONL (plan --output)")
    reval.add_argument("--output", type=Path, default=None)
    reval.add_argument("--max-operations", type=int, default=4)
    reval.add_argument("--max-transitions", type=int, default=2)
    reval.add_argument("--max-workloads", type=int, default=4)
    reval.add_argument("--execution-subset", type=int, default=2)
    reval.add_argument("--full-atomic", action="store_true")
    reval.add_argument("--capability-policy", choices=sorted(capability_files.POLICIES),
                       default="measured")
    reval.set_defaults(func=cmd_revalidate)

    execute_cmd = sub.add_parser("execute", help="execute representative generated plans")
    execute_cmd.add_argument("--client", required=True)
    execute_cmd.add_argument("--server", required=True)
    execute_cmd.add_argument("--upgrade-to-server", default=None)
    execute_cmd.add_argument("--project", default="icebergcompat")
    execute_cmd.add_argument("--rest-url", default="http://localhost:8181")
    execute_cmd.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    execute_cmd.add_argument("--format", type=int, default=2)
    execute_cmd.add_argument("--kind", default=None)
    execute_cmd.add_argument(
        "--operation", action="append", default=None,
        help="atomic probe(s) for this inventory operation, one per adapter binding, "
             "from the seeded root (repeatable; Phase 4 batches). Without it the single "
             "representative atomic plan is selected as before",
    )
    execute_cmd.add_argument("--run-id", default=None)
    execute_cmd.add_argument(
        "--mutate", action="store_true",
        help="inject a deliberately wrong expected row; the oracle must detect it",
    )
    execute_cmd.add_argument(
        "--capability-policy", choices=sorted(capability_files.POLICIES),
        default=capability_files.DEFAULT_POLICY,
        help="capability admission policy (D11): 'observe' (default during Phase 4 "
             "Step 4: adapter claims may admit) or 'measured' (stateful/dynamic need a "
             "measured spec/capability entry; the policy from Step 5)",
    )
    execute_cmd.set_defaults(func=cmd_execute)

    atomic_cmd = sub.add_parser(
        "atomic-suite",
        help="Phase 4 Step 5: generate / verify / select / run the full Atomic suite",
    )
    atomic_cmd.add_argument("action", choices=["generate", "verify", "select", "run",
                                               "export", "revalidate"])
    atomic_cmd.add_argument("--candidate-id", action="append", default=None,
                            help="export only these candidates (repeatable)")
    atomic_cmd.add_argument(
        "--capability-policy", choices=sorted(capability_files.POLICIES), default="measured",
        help="D11: the suites are generated under 'measured' (atomic cases are capability "
             "probes under either policy)")
    atomic_cmd.add_argument("--run-id", default=None)
    atomic_cmd.add_argument("--output", type=Path, default=None, help="manifest JSONL path")
    atomic_cmd.add_argument("--write-summary", action="store_true",
                            help="also write the committed summary reports/atomic_suite.json")
    atomic_cmd.add_argument("--summary", type=Path, default=None,
                            help="summary to verify against (default: the committed one)")
    atomic_cmd.add_argument("--manifest", type=Path, default=None,
                            help="manifest JSONL to select or run from")
    atomic_cmd.add_argument("--case-id", action="append", default=None)
    atomic_cmd.add_argument("--lane", action="append", default=None,
                            choices=("adopted", "experimental_v4", "experimental_main"),
                            help="export: only these lanes (repeatable; default all)")
    atomic_cmd.add_argument("--representative", action="store_true",
                            help="run the deterministic representative selection")
    atomic_cmd.add_argument("--seed", default="phase4-step5")
    atomic_cmd.add_argument("--server", default="1.12.0",
                            help="server release of the running stack")
    atomic_cmd.add_argument("--client", action="append", default=None,
                            help="client release(s) for the selection (repeatable)")
    atomic_cmd.add_argument("--formats", type=int, nargs="+", default=[1, 2, 3])
    atomic_cmd.add_argument("--project", default="icebergcompat")
    atomic_cmd.add_argument("--rest-url", default="http://localhost:8181")
    atomic_cmd.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    atomic_cmd.add_argument("--mutate", action="store_true")
    atomic_cmd.set_defaults(func=cmd_atomic_suite)

    st_cmd = sub.add_parser("stateful-suite",
                            help="Phase 4 Step 6: select / revalidate / export / run")
    st_cmd.add_argument("action", choices=["select", "revalidate", "export", "run"])
    st_cmd.add_argument("--lane", action="append", default=None,
                        choices=("adopted", "experimental_v4", "experimental_main"),
                        help="export: only these lanes (repeatable; default all)")
    st_cmd.add_argument("--manifest", type=Path,
                        default=REPO / "artifacts" / "stateful" / "stateful-manifest.jsonl")
    st_cmd.add_argument("--output", type=Path, default=None)
    st_cmd.add_argument("--candidate-id", action="append", default=None)
    st_cmd.add_argument("--client", default="1.12.0")
    st_cmd.add_argument("--server", default="1.12.0")
    st_cmd.add_argument("--run-id", default=None)
    st_cmd.add_argument("--project", default="icebergcompat")
    st_cmd.add_argument("--rest-url", default="http://localhost:8181")
    st_cmd.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    st_cmd.add_argument("--mutate", action="store_true")
    st_cmd.add_argument("--session-pool", action="store_true",
                        help="run spark-sql calls in pooled applications (D22)")
    st_cmd.set_defaults(func=cmd_stateful_suite)

    dy_cmd = sub.add_parser("dynamic-suite",
                            help="Phase 4 Step 7: generate / verify / select / export / "
                                 "revalidate / run")
    dy_cmd.add_argument("action", choices=["generate", "verify", "select", "export",
                                           "revalidate", "run"])
    dy_cmd.add_argument("--dir", type=Path, default=REPO / "artifacts" / "dynamic")
    dy_cmd.add_argument("--lane", action="append", default=None,
                        choices=("adopted", "experimental_v4", "experimental_main"),
                        help="export: only these lanes (repeatable; default all)")
    dy_cmd.add_argument("--stateful-manifest", type=Path,
                        default=REPO / "artifacts" / "stateful" / "stateful-manifest.jsonl")
    dy_cmd.add_argument("--workers", type=int, default=None)
    dy_cmd.add_argument("--write-summary", action="store_true")
    dy_cmd.add_argument("--output", type=Path, default=None)
    dy_cmd.add_argument("--candidate-id", action="append", default=None)
    dy_cmd.add_argument("--run-id", default=None)
    dy_cmd.add_argument("--project", default="icebergcompat")
    dy_cmd.add_argument("--rest-url", default="http://localhost:8181")
    dy_cmd.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    dy_cmd.add_argument("--mutate", action="store_true")
    dy_cmd.add_argument("--fresh-processes", action="store_true",
                        help="the default: a new spark-sql process per call (kept so "
                             "older command lines still parse)")
    dy_cmd.add_argument("--session-pool", action="store_true",
                        help="EXPLORATORY (D22, deferred to Phase 4.5): run spark-sql "
                             "calls in pooled applications; not validated as equivalent")
    dy_cmd.set_defaults(func=cmd_dynamic_suite)

    record_cmd = sub.add_parser(
        "capability-record",
        help="record measured SUPPORTED capability from an execute run's atomic cases",
    )
    record_cmd.add_argument("--run", required=True, help="run id under artifacts/")
    record_cmd.add_argument(
        "--artifacts", type=Path, default=None,
        help="artifacts directory (default: $ICEBERG_COMPAT_ARTIFACTS, else ./artifacts)",
    )
    record_cmd.add_argument(
        "--dry-run", action="store_true", help="report what would be recorded; write nothing",
    )
    record_cmd.set_defaults(func=cmd_capability_record)

    controls_cmd = sub.add_parser("controls", help="required same-version restart controls")
    controls_cmd.add_argument("--client", default="1.12.0")
    controls_cmd.add_argument("--server", default="1.12.0")
    controls_cmd.add_argument("--project", default="icebergcompat")
    controls_cmd.add_argument("--rest-url", default="http://localhost:8181")
    controls_cmd.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    controls_cmd.add_argument("--format", type=int, default=2)
    controls_cmd.add_argument("--run-id", default=None)
    controls_cmd.set_defaults(func=cmd_controls)

    report_cmd = sub.add_parser("report", help="aggregated coverage and compatibility report")
    report_cmd.add_argument("--output", type=Path, default=None)
    report_cmd.set_defaults(func=cmd_report)

    ext = sub.add_parser("extensibility", help="synthetic future-format extensibility test")
    ext.add_argument("--run-id", default=None)
    ext.set_defaults(func=cmd_extensibility)

    gate10 = sub.add_parser("gate10", help="run Phase 3 acceptance gate 10 (replay)")
    gate10.add_argument("--client", default="1.12.0")
    gate10.add_argument("--server", default="1.12.0")
    gate10.add_argument("--project", default="icebergreplay")
    gate10.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    gate10.add_argument("--format", type=int, default=2)
    gate10.add_argument("--case-id", default="CASE-REPLAY-001")
    gate10.add_argument("--run-id", default=None)
    gate10.set_defaults(func=cmd_gate10)

    replay_cmd = sub.add_parser("replay", help="replay a case from its manifest")
    replay_cmd.add_argument("--manifest", type=Path, required=True)
    replay_cmd.add_argument("--project", default="icebergreplay")
    replay_cmd.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    replay_cmd.add_argument("--keep-up", action="store_true")
    replay_cmd.set_defaults(func=lambda a: (
        print(json.dumps(
            replay_runner.replay(a.manifest, repo=REPO, project=a.project,
                                 jars_dir=a.jars_dir, keep_up=a.keep_up).as_dict(),
            indent=2, default=str)
        ) or EXIT_OK
    ))

    gate9 = sub.add_parser("gate9", help="run Phase 3 acceptance gate 9 (failure semantics)")
    gate9.add_argument("--client", default="1.12.0")
    gate9.add_argument("--server", default="1.12.0")
    gate9.add_argument("--project", default="icebergcompat")
    gate9.add_argument("--rest-url", default="http://localhost:8181")
    gate9.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    gate9.add_argument("--only", default=None)
    gate9.add_argument("--run-id", default=None)
    gate9.set_defaults(func=cmd_gate9)

    q2 = sub.add_parser("q2", help="run the Q2 metadata-table investigation")
    q2.add_argument("--oldest", default="1.10.1")
    q2.add_argument("--newest", default="1.12.0")
    q2.add_argument("--project", default="icebergcompat")
    q2.add_argument("--rest-url", default="http://localhost:8181")
    q2.add_argument(
        "--control-catalog-port", default="8183",
        help="host port of this project's `control-catalog` (Lakekeeper); must match "
             "the CONTROL_CATALOG_PORT rendered into .env, or the control is read "
             "from another project's stack",
    )
    q2.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    q2.add_argument("--run-id", default=None)
    q2.set_defaults(func=cmd_q2)

    v4s = sub.add_parser("v4-slice", help="run the V4 experimental vertical slice")
    v4s.add_argument("--oldest", default="1.10.1")
    v4s.add_argument("--newest", default="1.12.0")
    v4s.add_argument("--project", default="icebergcompat")
    v4s.add_argument("--rest-url", default="http://localhost:8181")
    v4s.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    v4s.add_argument("--run-id", default=None)
    v4s.add_argument(
        "--only", default=None,
        help="comma-separated sections for a targeted rerun (atomic, stateful, delete, "
             "dynamic, server_transitions, client_transitions, rest_probe); the "
             "durable ledger is only rewritten by a full run")
    v4s.set_defaults(func=cmd_v4_slice)

    gate8 = sub.add_parser("gate8", help="run Phase 3 acceptance gate 8 (physical state)")
    gate8.add_argument("--client", default="1.12.0")
    gate8.add_argument("--server", default="1.12.0")
    gate8.add_argument("--project", default="icebergcompat")
    gate8.add_argument("--rest-url", default="http://localhost:8181")
    gate8.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    gate8.add_argument("--run-id", default=None)
    gate8.set_defaults(func=cmd_gate8)

    gate7 = sub.add_parser("gate7", help="run Phase 3 acceptance gate 7 (operation granularity)")
    gate7.add_argument("--client", default="1.10.1")
    gate7.add_argument("--server", default="1.10.1")
    gate7.add_argument("--project", default="icebergcompat")
    gate7.add_argument("--rest-url", default="http://localhost:8181")
    gate7.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    gate7.add_argument("--format", type=int, default=2)
    gate7.add_argument("--only", default=None)
    gate7.add_argument("--run-id", default=None)
    gate7.set_defaults(func=cmd_gate7)

    gate4 = sub.add_parser("gate4", help="run Phase 3 acceptance gate 4 (server-only upgrade)")
    gate4.add_argument("--client", default="1.10.1")
    gate4.add_argument("--server-from", default="1.10.1")
    gate4.add_argument("--server-to", default="1.12.0")
    gate4.add_argument("--project", default="icebergcompat")
    gate4.add_argument("--rest-url", default="http://localhost:8181")
    gate4.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    gate4.add_argument("--format", type=int, default=2)
    gate4.add_argument("--lanes", default="retained,fresh")
    gate4.add_argument("--run-id", default=None)
    gate4.set_defaults(func=cmd_gate4)

    gate5 = sub.add_parser("gate5", help="run Phase 3 acceptance gate 5 (upgrade extensions)")
    gate5.add_argument("--client-old", default="1.10.1")
    gate5.add_argument("--client-new", default="1.12.0")
    gate5.add_argument("--server-old", default="1.10.1")
    gate5.add_argument("--server-new", default="1.12.0")
    gate5.add_argument("--project", default="icebergcompat")
    gate5.add_argument("--rest-url", default="http://localhost:8181")
    gate5.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    gate5.add_argument("--format", type=int, default=2)
    gate5.add_argument("--only", default=None, help="run a single path by key")
    gate5.add_argument("--run-id", default=None)
    gate5.add_argument(
        "--capability-policy", choices=sorted(capability_files.POLICIES),
        default=capability_files.DEFAULT_POLICY,
        help="capability admission policy (D11): 'observe' (default during Phase 4 "
             "Step 4: adapter claims may admit) or 'measured' (stateful/dynamic need a "
             "measured spec/capability entry; the policy from Step 5)",
    )
    gate5.set_defaults(func=cmd_gate5)

    gate6 = sub.add_parser("gate6", help="run Phase 3 acceptance gate 6 (interactions)")
    gate6.add_argument("--client-old", default="1.10.1")
    gate6.add_argument("--client-new", default="1.12.0")
    gate6.add_argument("--server", default="1.10.1")
    gate6.add_argument("--project", default="icebergcompat")
    gate6.add_argument("--rest-url", default="http://localhost:8181")
    gate6.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    gate6.add_argument("--format", type=int, default=2)
    gate6.add_argument("--skip-coexistence", action="store_true")
    gate6.add_argument("--run-id", default=None)
    gate6.set_defaults(func=cmd_gate6)

    rest = sub.add_parser(
        "rest-contract",
        help="grade REST.BAD_REQUEST_IS_400 on adopted formats V1-V3 (O2)",
    )
    rest.add_argument("--server", required=True)
    rest.add_argument("--client", required=True,
                      help="Spark client pin for the Spark-anchored cases")
    rest.add_argument("--formats", default="1,2,3")
    rest.add_argument("--project", default="icebergcompat")
    rest.add_argument("--rest-url", default="http://localhost:8181")
    rest.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    rest.add_argument("--run-id")
    rest.set_defaults(func=cmd_rest_contract)

    bench = sub.add_parser("bench", help="Phase 4.5 benchmark: select, census, env, run")
    bench.add_argument("action", choices=["select", "census", "env", "run", "plan-budget",
                                          "plan-stage2", "progress", "plan-continue", "diff"])
    bench.add_argument("--prior-run", action="append", default=None,
                       help="plan-continue: an executed run counted against the budget")
    bench.add_argument("--stage1-run", default="p45-b1000-stage1")
    bench.add_argument("--stage1-artifacts", default=None,
                       help="artifacts directory holding the stage-1 run (default ./artifacts)")
    bench.add_argument("--budget", type=int, default=1000)
    bench.add_argument("--frozen", type=Path, default=PHASE45_FROZEN,
                       help="directory holding the frozen atomic/stateful manifests and "
                            "the dynamic suite directory")
    bench.add_argument("--seed", default="phase45-p01")
    bench.add_argument("--output", type=Path, default=None)
    bench.add_argument("--selection", type=Path,
                       default=PHASE45_REPORTS / "benchmark_selection.json")
    bench.add_argument("--label", default="baseline")
    bench.add_argument("--repeat", type=int, default=1)
    bench.add_argument("--policy", default="isolation-first")
    bench.add_argument("--session-pool", action="store_true")
    bench.add_argument("--pool-max-apps", type=int, default=3,
                       help="live pooled applications per worker (memory headroom)")
    bench.add_argument("--order", choices=["canonical", "scheduled"], default="canonical")
    bench.add_argument("--calibrate", action="store_true",
                       help="measure a trivial spark-sql call per client release first")
    bench.add_argument("--limit", type=int, default=None)
    bench.add_argument("--workers", type=int, default=1,
                       help="total workers sharing this run (one process and stack each)")
    bench.add_argument("--worker-index", type=int, default=0)
    bench.add_argument("--recover", action="store_true",
                       help="quarantine RECOVERY_REQUIRED attempts (kill and verify no "
                            "client is left, capture the state they left) and re-queue "
                            "them as fresh whole-case attempts")
    bench.add_argument("--suite", action="append", default=None,
                       choices=["atomic", "stateful", "dynamic"])
    bench.add_argument("--run-id", default=None)
    bench.add_argument("--project", default="icebergcompat")
    bench.add_argument("--rest-url", default="http://localhost:8181")
    bench.add_argument("--jars-dir", type=Path, default=REPO / "infra" / "jars")
    bench.set_defaults(func=cmd_bench)

    status = sub.add_parser("status", help="regenerate STATUS.md from real data")
    status.add_argument("--output", type=Path, default=REPO / "STATUS.md")
    status.add_argument(
        "--artifacts", type=Path, default=None,
        help="run evidence directory (default: $ICEBERG_COMPAT_ARTIFACTS, else "
             "./artifacts). A worktree passes the primary checkout's artifacts/; "
             "status refuses to render if attestations or a coverage ledger are missing",
    )
    status.set_defaults(func=cmd_status)

    return parser


def _uses_stack(args: argparse.Namespace) -> bool:
    """Commands that act on a running stack (RL-0091). Generation, selection, export
    and revalidation are offline even when they accept --project."""
    if not hasattr(args, "project") or args.func is cmd_render_env:
        return False
    return getattr(args, "action", "run") == "run"


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if not _uses_stack(args):
        return int(args.func(args))
    from .services import stacklock

    try:
        with stacklock.hold(args.project, " ".join(argv or sys.argv[1:])[:200]):
            return int(args.func(args))
    except stacklock.StackBusy as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return EXIT_BLOCKED


if __name__ == "__main__":
    raise SystemExit(main())
