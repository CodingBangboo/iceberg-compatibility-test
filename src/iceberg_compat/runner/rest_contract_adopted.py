"""Phase 4 open item O2: the REST 400 contract, graded on adopted formats V1-V3.

The Apache REST fixture answers an unparseable or unknown request with HTTP 500 and
an HTML page, where the adopted OpenAPI requires 400 and an ``IcebergErrorResponse``
(``v4_verdicts.CONTRACTS["REST.BAD_REQUEST_IS_400"]``). Phase 3 graded that only on
V4 cells, although the client-free probe already showed it for every fixture release.
This module grades it where it belongs, on V1-V3.

Two kinds of case per (server, format):

``client_free``
    The existing probe bodies that need no V4 (``unknown_update``,
    ``wrong_field_type``), sent over plain HTTP to a fresh table of that format.
``spark_anchored``
    Spark (a pinned stable client) creates and populates a real table of that format,
    the same ``unknown_update`` body is sent to *that* table, then Spark reads it back.
    The table state, its snapshots and the read-back are a real client's; the invalid
    request is not. **No stable Spark client emits an unparseable commit against
    another stable server**: the request wire format (MetadataUpdateParser,
    UpdateRequirementParser, SnapshotParser, statistics, specs, refs) is identical
    across 1.10.1-1.12.0 apart from compiler-level changes (reconciliation ledger
    RL-0003). So there is no Spark-SQL route to this defect on the stable pins, and
    this case does not pretend there is one.

Every case is graded by ``v4_verdicts.grade_rest_contract_http`` with the
no-forbidden-mutation evidence taken from the authoritative catalog row, metadata.json
and an object listing (``reconciliation``), never from the server under test. The
attribution is the fixture's request handling, as in F-01 and F-V4-03.
"""

from __future__ import annotations

import time
from pathlib import Path

from ..adapters import spark
from ..services import jars as jars_service
from ..services.state import StackContext
from . import reconciliation
from . import rest_contract_probe as probe
from . import v4_verdicts as verdicts

ADOPTED_FORMATS = (1, 2, 3)
#: Probe bodies that are invalid on any format. The V4-shaped snapshot probe is
#: excluded on purpose: it tests a draft-format field, not request validation.
ADOPTED_PROBES = ("unknown_update", "wrong_field_type")
ATTRIBUTION = (
    "Apache REST fixture request handling (RESTCatalogServlet parses the body before "
    "the exception mapping); the same defect graded on V4 in F-V4-03. A server "
    "conformance defect of the fixture, not an Iceberg table-format result"
)
RELATED_OPERATION = "CAT.commit_unknown"


def _attempt(ctx: StackContext, base: str, namespace: str, table: str, body: dict,
             *, rows_reader=None) -> dict:
    """Send one invalid commit and grade it from independent evidence."""
    before = reconciliation.capture_commit_state(ctx, table, namespace)
    rows_before = rows_reader() if rows_reader else None
    response = probe._http(f"{base}/namespaces/{namespace}/tables/{table}", "POST", body)
    after = reconciliation.capture_commit_state(ctx, table, namespace)
    reconciled = reconciliation.reconcile(before, after)
    rows_changed = None
    rows_after = None
    if rows_reader:
        rows_after = rows_reader()
        if rows_before is not None and rows_after is not None:
            rows_changed = sorted(map(str, rows_before)) != sorted(map(str, rows_after))
    mutation = reconciliation.mutation_from(reconciled, rows_changed=rows_changed)
    graded = verdicts.grade_rest_contract_http(
        status=response["status"], body=response["body"],
        content_type=response["content_type"],
        reconciliation=reconciled, mutation=mutation,
    )
    graded["body_excerpt"] = response["body"][:300]
    if rows_reader:
        graded["client_read_back"] = {
            "rows_before": rows_before, "rows_after": rows_after,
            "rows_changed": rows_changed,
        }
    return graded


def run(ctx: StackContext, *, jars_dir: Path, client: str,
        formats: tuple[int, ...] = ADOPTED_FORMATS) -> dict:
    """All client-free and Spark-anchored cases on the running server."""
    server = ctx.server_release or "?"
    base = f"{ctx.rest_url.rstrip('/')}/v1"
    stamp = int(time.time())
    cases: list[dict] = []
    jars = jars_service.classpath(jars_dir, client)

    for fmt in formats:
        if fmt not in ADOPTED_FORMATS:
            raise ValueError(f"format {fmt} is not adopted; V4 has its own lane")
        # ---- client-free: one fresh table per probe body -------------------------
        for name in ADOPTED_PROBES:
            namespace = f"rest400_cf_v{fmt}_{stamp}"
            table = name
            setup_ns = probe._http(f"{base}/namespaces", "POST", {"namespace": [namespace]})
            setup = probe._http(
                f"{base}/namespaces/{namespace}/tables", "POST",
                {"name": table, "schema": probe.SCHEMA,
                 "properties": {"format-version": str(fmt)}},
            )
            case = {
                "key": f"client_free.{name}.v{fmt}", "kind": "client_free",
                "probe": name, "server": server, "client": None,
                "table_format": fmt, "namespace": namespace, "table": table,
                "related_operation": RELATED_OPERATION, "attribution": ATTRIBUTION,
                "setup_status": {"namespace": setup_ns["status"], "table": setup["status"]},
            }
            if setup["status"] != 200:
                case.update(verdict="BLOCKED_FIXTURE",
                            reason="could not create the probe table; nothing measured",
                            setup_body=setup["body"][:300])
            else:
                case.update(_attempt(ctx, base, namespace, table, probe.PROBES[name]))
            cases.append(case)

        # ---- Spark-anchored: a real client's table, a real client's read-back ----
        namespace = f"rest400_sp_v{fmt}_{stamp}"
        table = "t"
        fq = f"{namespace}.{table}"
        create = spark.run_sql(ctx.spark_container, (
            f"CREATE NAMESPACE IF NOT EXISTS {namespace};\n"
            f"CREATE TABLE {fq} (id INT NOT NULL, v STRING) USING iceberg "
            f"TBLPROPERTIES ('format-version'='{fmt}');\n"
            f"INSERT INTO {fq} VALUES (1, 'a'), (2, 'b');\n"
            f"INSERT INTO {fq} VALUES (3, 'c');"
        ), jars)

        def read_rows() -> list | None:
            result = spark.run_sql(
                ctx.spark_container,
                f"SELECT {spark.json_row('id', 'v')} FROM {fq} ORDER BY id;", jars,
            )
            return result.rows if result.ok else None

        case = {
            "key": f"spark_anchored.unknown_update.v{fmt}", "kind": "spark_anchored",
            "probe": "unknown_update", "server": server, "client": client,
            "table_format": fmt, "namespace": namespace, "table": table,
            "related_operation": RELATED_OPERATION, "attribution": ATTRIBUTION,
            "request_origin": (
                "client-free HTTP: no stable Spark client emits an unparseable commit "
                "against a stable server (RL-0003)"),
            "spark_setup_ok": create.ok,
        }
        if not create.ok:
            case.update(verdict="BLOCKED_FIXTURE",
                        reason="Spark could not create and populate the table",
                        stderr_tail=create.stderr.splitlines()[-6:])
        else:
            graded = _attempt(ctx, base, namespace, table, probe.PROBES["unknown_update"],
                              rows_reader=read_rows)
            seeded = (graded.get("client_read_back") or {}).get("rows_before") or []
            if len(seeded) != 3:
                graded = dict(graded, verdict="BLOCKED_FIXTURE", reason=(
                    f"fixture not validated: expected 3 seeded rows, Spark read {seeded}"))
            case.update(graded)
        cases.append(case)

    return {
        "contract": "REST.BAD_REQUEST_IS_400",
        "server": server,
        "spark_client": client,
        "formats": list(formats),
        "lane": "adopted",
        "cases": cases,
        "verdicts": sorted({c["verdict"] for c in cases}),
        "note": (
            "Graded on adopted formats V1-V3 (Phase 4 O2). The invalid request is "
            "client-free in every case; the Spark-anchored cases put it against a real "
            "client's table and read it back."),
    }
