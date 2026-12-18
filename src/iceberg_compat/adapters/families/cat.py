"""CAT family adapters (Phase 4 Batch E, A-P4-2: in scope via the REST endpoints and
Spark SQL).

The actor is always the Spark client (``scope.json``: standalone REST protocol
conformance is out of scope). Client-free REST requests appear only on the ORACLE side
(reading ``/v1/config``, probing whether the fixture paginates or vends credentials),
never as the operation under test.

Adapters: config_defaults, endpoint_discovery, pagination, cached_reload, credentials,
commit_conflict, commit_unknown, purge_owner. Dispositions (no adapter):

* **CAT.multi_commit -- NOT_APPLICABLE.** No class in the Spark runtime of either pinned
  end (``org/apache/iceberg/spark/**``, ``org/apache/spark/**`` in
  iceberg-spark-runtime-3.5_2.12 1.10.1 and 1.12.0) references ``commitTransaction``
  (MEASURED by grep over the extracted jars). A multi-table commit is reachable only
  through the Iceberg Java API, which ``scope.json#/fixture_policy`` keeps out of the
  target operations ("Spark target operations only"). The server does advertise
  ``POST /v1/{prefix}/transactions/commit``; that is server capability, not a Spark
  operation.
* **CAT.credential_expiry -- BLOCKED_FIXTURE.** Nothing expires because nothing is
  vended: the CAT.credentials fixture validation (below) shows every fixture release
  answering a load with ``X-Iceberg-Access-Delegation: vended-credentials`` with no
  ``config`` and no ``storage-credentials``, and not advertising the credentials
  endpoint. Recorded in ``spec/capability/cat.json`` from those measured runs.

CAT.commit_conflict and CAT.commit_unknown reuse gate 9 (``runner/failures.py``)
unchanged: its concurrency cases and its response-loss case with ``reconcile_commit``
(outcome decided from the catalog and committed rows, never from the client). This
module calls those cases; it does not reimplement them.

HTTP-layer attribution (adr/0006, RL-0020): a REST failure is attributed through the
Lakekeeper control before it is called an Iceberg result. CAT.config_defaults uses a
NESTED namespace on purpose, so the F-01 mechanism (client 1.10.1 sends the ``%1F``
separator; the 1.12.0 fixture's Jetty rejects it) is exercised outside META.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request

from .. import spark
from ..base import _literal
from ...runner import failures as gate9
from . import _special as sp
from ._special import FixtureInvalid, SurfaceAdapter, SurfaceResult, check, verdict

FAMILY = "CAT"

ROWS = [{"id": 1, "p": "a", "v": 10, "note": "c1"}, {"id": 2, "p": "b", "v": 20, "note": None}]
COLUMNS = ("id", "p", "v", "note")
SCHEMA_SQL = "id INT, p STRING, v INT, note STRING"
PAGE_TABLES = 5
PAGE_SIZE = 2


def _values(rows) -> str:
    return ", ".join("(" + ", ".join(_literal(r[c]) for c in COLUMNS) + ")" for r in rows)


def rest_get(ctx, path: str, headers: dict | None = None) -> dict:
    """Client-free GET on the server under test. ORACLE side only."""
    url = f"{ctx.rest_url.rstrip('/')}/v1/{path.lstrip('/')}"
    request = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = response.read().decode()
            return {"status": response.status, "body": json.loads(body) if body else None}
    except urllib.error.HTTPError as exc:
        return {"status": exc.code, "body": exc.read().decode(errors="replace")[:400]}
    except (urllib.error.URLError, json.JSONDecodeError) as exc:
        return {"status": None, "error": str(exc)[:300]}



def _cell_format(state) -> int:
    """RL-0098: the table format of the cell this operation is graded in."""
    return state.table.format_version or 2


def _fmt(state) -> str:
    """TBLPROPERTIES binding an operation's own table to the cell format (RL-0098).
    Before Step 9 these tables took the release default (V2) in every cell, and the
    results were filed (and recorded as measured capability) under V1/V3/V4."""
    return f" TBLPROPERTIES ('format-version'='{_cell_format(state)}')"

class CatOp(SurfaceAdapter):
    doc_evidence = ("Iceberg REST catalog spec (open-api/rest-catalog-open-api.yaml: "
                    "config, endpoints, pagination, access delegation, commit "
                    "requirements, purgeRequested) and Iceberg Spark configuration docs")
    tags = ("catalog",)

    def __init__(self, operation_id: str) -> None:
        self.operation_id = operation_id

    def table(self, state, suffix: str = "") -> str:
        return f"{state.namespace}.{self.name(suffix)}"


# ---------------------------------------------------------------------------------

class ConfigDefaults(CatOp):
    """Server defaults < client properties < server overrides, then a data operation.

    The client sets ``namespace-separator=%1F``. Where the server overrides the
    separator, precedence says the override wins; on the 1.12.0 fixture, whose Jetty
    rejects ``%1F`` in a path, the nested-namespace operation can only succeed if it
    did. A client that predates the property (1.10.1) always sends ``%1F``.
    """

    #: Catalog configuration / listing: the requested table format does not reach it
    #: (its tables are created with the server default). Atomic suite: format N/A.
    format_independent = True

    NS = "p4e_cfg"
    CHILD = "n1"
    CLIENT_CONF = ["--conf", f"spark.sql.catalog.{spark.CATALOG}.namespace-separator=%1F"]

    def __init__(self) -> None:
        super().__init__("CAT.config_defaults")

    def nested(self) -> str:
        return f"{self.NS}.{self.CHILD}"

    def surface_statements(self, state, args, actor) -> list[str]:
        fq = f"{self.nested()}.{self.name()}"
        return [f"CREATE NAMESPACE IF NOT EXISTS {self.NS}",
                f"CREATE NAMESPACE IF NOT EXISTS {self.nested()}",
                f"DROP TABLE IF EXISTS {fq}",
                f"CREATE TABLE {fq} ({SCHEMA_SQL}) USING iceberg{_fmt(state)}",
                f"INSERT INTO {fq} VALUES {_values(ROWS)}"]

    def prepare_surface(self, ctx, state, args, jars) -> dict:
        config = rest_get(ctx, "config")
        if config.get("status") != 200:
            raise FixtureInvalid(self.operation_id, {"config": config})
        overrides = (config["body"] or {}).get("overrides") or {}
        # Does the server's HTTP layer accept the client's own value in a path? Probed
        # client-free on a namespace that need not exist (404 = accepted, 400 = rejected).
        probe = rest_get(ctx, f"namespaces/{self.NS}%1F{self.CHILD}-probe")
        return {"config": config["body"], "server_overrides": overrides,
                "server_answer_to_client_separator_in_path": probe.get("status"),
                "client_property": {"namespace-separator": "%1F"}}

    def run_surface(self, ctx, state, args, statements, jars, prepared=None) -> SurfaceResult:
        run = sp.run_sql(ctx, jars, statements, extra_conf=self.CLIENT_CONF)
        return SurfaceResult(run.returncode, run.stdout, run.stderr, [], {})

    def verify_success(self, ctx, state, args, run, jars, prepared=None, mutate=False) -> dict:
        prepared = prepared or {}
        names = sp.catalog_names(ctx, self.nested())
        namespaces = sp.catalog_namespaces(ctx)
        read = sp.run_sql(ctx, jars, [f"SELECT {spark.json_row(*COLUMNS)} FROM "
                                      f"{self.nested()}.{self.name()}"],
                          extra_conf=self.CLIENT_CONF)
        expected = sp.mutated_rows(ROWS) if mutate else ROWS
        override = prepared.get("server_overrides", {}).get("namespace-separator")
        checks = {
            "nested_namespace_in_catalog_db": check(
                self.nested() in (namespaces.get("namespaces") or []), self.nested(),
                namespaces.get("namespaces")),
            "table_in_nested_namespace": check(
                self.name() in (names.get("tables") or []), self.name(), names.get("tables")),
            "rows_exact": sp.rows_check(expected, read.rows if read.ok else None),
        }
        precedence = {
            "server_override": override,
            "client_property": "%1F",
            "server_rejects_client_value_in_path":
                prepared.get("server_answer_to_client_separator_in_path") == 400,
            "inference": (
                "the operation succeeded on a server that rejects the client's value, so "
                "the server override was applied over the client property"
                if override and prepared.get("server_answer_to_client_separator_in_path") == 400
                else "no override, or the server accepts the client's value: the "
                     "operation succeeding does not discriminate precedence here"),
        }
        return verdict(checks, precedence=precedence, config=prepared.get("config"))


class EndpointDiscovery(CatOp):
    """A real table operation whose route the server must advertise: RENAME TABLE."""

    NEEDED = ("POST /v1/{prefix}/tables/rename", "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}")

    def __init__(self) -> None:
        super().__init__("CAT.endpoint_discovery")

    def surface_statements(self, state, args, actor) -> list[str]:
        return [f"ALTER TABLE {self.table(state, '_a')} RENAME TO {self.table(state, '_b')}"]

    def prepare_surface(self, ctx, state, args, jars) -> dict:
        produced = sp.run_sql(ctx, jars, [
            f"DROP TABLE IF EXISTS {self.table(state, '_a')}",
            f"DROP TABLE IF EXISTS {self.table(state, '_b')}",
            f"CREATE TABLE {self.table(state, '_a')} ({SCHEMA_SQL}) USING iceberg"
            f"{_fmt(state)}",
            f"INSERT INTO {self.table(state, '_a')} VALUES {_values(ROWS)}"])
        entry = sp.catalog_entry(ctx, state.namespace, self.name("_a"))
        config = rest_get(ctx, "config")
        if not produced.ok or not entry.get("exists") or config.get("status") != 200:
            raise FixtureInvalid(self.operation_id, {"sql_ok": produced.ok, "entry": entry,
                                                     "config": config})
        advertised = (config["body"] or {}).get("endpoints")
        return {"pointer": entry["metadata_location"], "advertised_endpoints": advertised}

    def verify_success(self, ctx, state, args, run, jars, prepared=None, mutate=False) -> dict:
        prepared = prepared or {}
        advertised = prepared.get("advertised_endpoints")
        old = sp.catalog_entry(ctx, state.namespace, self.name("_a"))
        new = sp.catalog_entry(ctx, state.namespace, self.name("_b"))
        read = sp.run_sql(ctx, jars, [f"SELECT {spark.json_row(*COLUMNS)} FROM "
                                      f"{self.table(state, '_b')}"])
        checks = {
            "route_advertised": check(
                advertised is None or all(e in advertised for e in self.NEEDED),
                list(self.NEEDED), advertised,
                "null means the server sent no endpoint list (client default set applies)"),
            "old_identifier_gone": check(old.get("exists") is False, False, old.get("exists")),
            "new_identifier_same_metadata": check(
                new.get("metadata_location") == prepared.get("pointer") and not mutate,
                prepared.get("pointer"), new.get("metadata_location")),
            "rows_exact": sp.rows_check(ROWS, read.rows if read.ok else None),
        }
        return verdict(checks)


class Pagination(CatOp):
    """SHOW TABLES with ``rest-page-size=2`` over 5 tables: no missing or duplicate id."""

    #: Catalog configuration / listing: the requested table format does not reach it
    #: (its tables are created with the server default). Atomic suite: format N/A.
    format_independent = True

    NS = "p4e_page"
    CONF = ["--conf", f"spark.sql.catalog.{spark.CATALOG}.rest-page-size={PAGE_SIZE}"]

    def __init__(self) -> None:
        super().__init__("CAT.pagination")

    def tables(self) -> list[str]:
        return [f"t{i}" for i in range(PAGE_TABLES)]

    def surface_statements(self, state, args, actor) -> list[str]:
        return [f"SHOW TABLES IN {self.NS}"]

    def prepare_surface(self, ctx, state, args, jars) -> dict:
        statements = [f"CREATE NAMESPACE IF NOT EXISTS {self.NS}"]
        for name in sp.catalog_names(ctx, self.NS).get("tables") or []:
            if name not in self.tables():
                statements.append(f"DROP TABLE IF EXISTS {self.NS}.{name}")
        statements += [f"CREATE TABLE IF NOT EXISTS {self.NS}.{t} (id INT) USING iceberg"
                       for t in self.tables()]
        produced = sp.run_sql(ctx, jars, statements)
        names = sp.catalog_names(ctx, self.NS)
        page = rest_get(ctx, f"namespaces/{self.NS}/tables?pageSize={PAGE_SIZE}")
        token = (page.get("body") or {}).get("next-page-token") if isinstance(
            page.get("body"), dict) else None
        checks = {
            "fixture_tables_in_catalog_db": check(
                produced.ok and names.get("tables") == self.tables(), self.tables(),
                names.get("tables")),
            "server_paginates": check(
                page.get("status") == 200 and token is not None, "a next-page-token",
                {"status": page.get("status"), "token": token},
                "otherwise the listing would never cross a page and the case is vacuous"),
        }
        result = verdict(checks)
        if not result["match"]:
            raise FixtureInvalid(self.operation_id, result)
        return {"fixture": result}

    def run_surface(self, ctx, state, args, statements, jars, prepared=None) -> SurfaceResult:
        run = sp.run_sql(ctx, jars, statements, extra_conf=self.CONF)
        # Every non-empty stdout line: SHOW TABLES rows are bare names, without a tab.
        rows = [line.split("\t") for line in run.stdout.splitlines() if line.strip()]
        return SurfaceResult(run.returncode, run.stdout, run.stderr, [], {"rows": rows})

    def verify_success(self, ctx, state, args, run, jars, prepared=None, mutate=False) -> dict:
        # spark-sql prints SHOW TABLES as bare names (RL-0051); see show_tables_names.
        from .table import show_tables_names
        listed = show_tables_names((getattr(run, "evidence", {}) or {}).get("rows") or [],
                                   self.NS)
        expected = sp.catalog_names(ctx, self.NS).get("tables") or []
        if mutate:
            expected = expected + ["p4e_phantom"]
        checks = {
            "listing_equals_catalog_db": check(sorted(listed) == sorted(expected),
                                               sorted(expected), sorted(listed)),
            "no_duplicates": check(len(listed) == len(set(listed)), len(set(listed)),
                                   len(listed)),
            "crossed_a_page_boundary": check(len(listed) > PAGE_SIZE, f"> {PAGE_SIZE}",
                                             len(listed)),
        }
        return verdict(checks, page_size=PAGE_SIZE)


class CachedReload(CatOp):
    """One session reads, another client process commits, the session refreshes."""

    APPENDED = {"id": 3, "p": "c", "v": 30, "note": "external"}

    def __init__(self) -> None:
        super().__init__("CAT.cached_reload")

    def surface_statements(self, state, args, actor) -> list[str]:
        t = self.table(state)
        return [f"-- session A: SELECT FROM {t}; external process: INSERT INTO {t}; "
                f"session A: REFRESH TABLE {t}; SELECT FROM {t}"]

    def prepare_surface(self, ctx, state, args, jars) -> dict:
        t = self.table(state)
        produced = sp.run_sql(ctx, jars, [f"DROP TABLE IF EXISTS {t}",
                                          f"CREATE TABLE {t} ({SCHEMA_SQL}) USING iceberg"
                                          f"{_fmt(state)}",
                                          f"INSERT INTO {t} VALUES {_values(ROWS)}"])
        entry = sp.catalog_entry(ctx, state.namespace, self.name())
        if not produced.ok or not entry.get("exists"):
            raise FixtureInvalid(self.operation_id, {"sql_ok": produced.ok, "entry": entry})
        return {"pointer": entry["metadata_location"]}

    def run_surface(self, ctx, state, args, statements, jars, prepared=None) -> SurfaceResult:
        t = self.table(state)
        select = f"SELECT {spark.json_row(*COLUMNS)} AS j FROM {t}"
        phases = [
            {"action": "sql", "statements": [select], "collect": True},
            {"action": "external_sql",
             "statements": [f"INSERT INTO {t} VALUES {_values([self.APPENDED])}"]},
            {"action": "sql", "statements": [select], "collect": True},
            {"action": "sql", "statements": [f"REFRESH TABLE {t}", select], "collect": True},
        ]
        run, events = sp.run_stream_driver(ctx, jars, phases, label=self.name())
        return SurfaceResult(run.returncode, run.stdout, run.stderr, [], {"events": events})

    def verify_success(self, ctx, state, args, run, jars, prepared=None, mutate=False) -> dict:
        events = (getattr(run, "evidence", {}) or {}).get("events") or []
        reads = sp.phase_records(events, "sql")

        def rows(record, i):
            try:
                return [json.loads(r["j"]) for r in record["results"][i]]
            except (KeyError, IndexError, TypeError):
                return None
        first = rows(reads[0], 0) if len(reads) > 0 else None
        before_refresh = rows(reads[1], 0) if len(reads) > 1 else None
        after_refresh = rows(reads[2], 1) if len(reads) > 2 else None
        entry = sp.catalog_entry(ctx, state.namespace, self.name())
        expected = ROWS + [self.APPENDED]
        if mutate:
            expected = sp.mutated_rows(expected)
        checks = {
            "session_saw_fixture_first": sp.rows_check(ROWS, first),
            "external_commit_moved_pointer": check(
                entry.get("metadata_location") not in (None, (prepared or {}).get("pointer")),
                "a new metadata location", entry.get("metadata_location")),
            "rows_visible_after_refresh": sp.rows_check(expected, after_refresh,
                                                        "same session, after REFRESH TABLE"),
        }
        return verdict(checks, observation_before_refresh={
            "rows": before_refresh,
            "note": "recorded, not asserted: a cached table may legitimately be stale "
                    "until refreshed or until the catalog cache expires"})


class Credentials(CatOp):
    """Vended credentials: read and write with ``X-Iceberg-Access-Delegation``."""

    HEADER = {"X-Iceberg-Access-Delegation": "vended-credentials"}
    CONF = ["--conf", f"spark.sql.catalog.{spark.CATALOG}.header.X-Iceberg-Access-Delegation="
            "vended-credentials"]

    def __init__(self) -> None:
        super().__init__("CAT.credentials")

    def surface_statements(self, state, args, actor) -> list[str]:
        t = self.table(state)
        return [f"INSERT INTO {t} VALUES {_values(ROWS[:1])}"]

    def prepare_surface(self, ctx, state, args, jars) -> dict:
        """Prove the fixture vends credentials before relying on it. It does not."""
        produced = sp.run_sql(ctx, jars, [f"DROP TABLE IF EXISTS {self.table(state)}",
                                          f"CREATE TABLE {self.table(state)} ({SCHEMA_SQL}) "
                                          f"USING iceberg{_fmt(state)}"])
        config = rest_get(ctx, "config")
        loaded = rest_get(ctx, f"namespaces/{state.namespace}/tables/{self.name()}",
                          headers=self.HEADER)
        endpoint = rest_get(ctx, f"namespaces/{state.namespace}/tables/{self.name()}/credentials",
                            headers=self.HEADER)
        body = loaded.get("body") if isinstance(loaded.get("body"), dict) else {}
        endpoints = ((config.get("body") or {}).get("endpoints") or []) if isinstance(
            config.get("body"), dict) else []
        cred_route = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"
        checks = {
            "fixture_table_created": check(produced.ok, True, produced.ok),
            "load_returns_storage_credentials": check(
                bool(body.get("storage-credentials")), "non-empty storage-credentials",
                body.get("storage-credentials")),
            "load_config_carries_credentials": check(
                any(k.startswith(("s3.access-key-id", "s3.session-token"))
                    for k in (body.get("config") or {})),
                "s3.access-key-id / s3.session-token in config",
                sorted((body.get("config") or {}).keys())),
            "credentials_endpoint_advertised": check(cred_route in endpoints, cred_route,
                                                     [e for e in endpoints if "credential" in e]),
        }
        detail = {"load_status": loaded.get("status"), "load_keys": sorted(body.keys()),
                  "credentials_endpoint_status": endpoint.get("status"),
                  "request_header": self.HEADER}
        result = verdict(checks, **detail)
        if not result["match"]:
            raise FixtureInvalid(self.operation_id, result)
        return {"fixture": result}

    def run_surface(self, ctx, state, args, statements, jars, prepared=None) -> SurfaceResult:
        run = sp.run_sql(ctx, jars, statements, extra_conf=self.CONF)
        return SurfaceResult(run.returncode, run.stdout, run.stderr, [], {})

    def verify_success(self, ctx, state, args, run, jars, prepared=None, mutate=False) -> dict:
        read = sp.run_sql(ctx, jars, [f"SELECT {spark.json_row(*COLUMNS)} FROM "
                                      f"{self.table(state)}"], extra_conf=self.CONF)
        secret = ctx.secret_key
        leaked = secret in (run.stdout + run.stderr + read.stdout + read.stderr)
        return verdict({
            "rows_exact": sp.rows_check(sp.mutated_rows(ROWS[:1]) if mutate else ROWS[:1],
                                        read.rows if read.ok else None),
            "no_secret_in_client_output": check(not leaked, False, leaked),
        })


class _Gate9(CatOp):
    """Run gate 9 cases (runner/failures.py) unchanged and grade from their assertions."""

    cases: tuple = ()

    def surface_statements(self, state, args, actor) -> list[str]:
        return [f"-- gate 9 case {c.__name__} (runner/failures.py), namespace "
                f"{gate9.NAMESPACE}" for c in self.cases]

    def run_surface(self, ctx, state, args, statements, jars, prepared=None) -> SurfaceResult:
        # Harness() derives jars from a jars directory; the executor already resolved
        # the classpath for this client, so the harness is given that classpath.
        harness = gate9.Harness.__new__(gate9.Harness)
        harness.ctx, harness.jars_dir, harness.jars = ctx, None, jars
        harness.table_format = _cell_format(state)  # RL-0098
        gate9._clear_stale_derby(ctx)
        results = [case(harness).as_dict() for case in self.cases]
        unresolved = [c for c in results if c.get("verdict") == "INCONCLUSIVE_COMMIT"]
        if unresolved:
            # Never graded as a pass or a correctness failure: reconciliation could not
            # decide. Surfaced as a non-zero run so the case cannot fold to a pass.
            return SurfaceResult(2, "", "INCONCLUSIVE: gate 9 reconciliation returned "
                                 "UNKNOWN; no outcome established\n", [], {"cases": results})
        return SurfaceResult(0, "", "", [], {"cases": results})

    def verify_success(self, ctx, state, args, run, jars, prepared=None, mutate=False) -> dict:
        cases = (getattr(run, "evidence", {}) or {}).get("cases") or []
        checks = {}
        for case in cases:
            for name, assertion in (case.get("assertions") or {}).items():
                checks[f"{case['key']}.{name}"] = assertion
            checks[f"{case['key']}.verdict"] = check(
                case.get("verdict") == "PASS_SUPPORTED" and not mutate, "PASS_SUPPORTED",
                case.get("verdict"))
        return verdict(checks, cases=[{k: c.get(k) for k in ("key", "verdict", "detail")}
                                      for c in cases],
                       method="gate 9 (runner/failures.py): unique markers, reconcile_commit "
                              "from catalog and committed rows, never the client's report")


class CommitConflict(_Gate9):
    """Stale requirements: concurrent commits must rebase or be refused, never lost."""

    cases = (gate9.case_non_conflicting, gate9.case_conflicting)

    def __init__(self) -> None:
        super().__init__("CAT.commit_conflict")


class CommitUnknown(_Gate9):
    """Response loss after commit: reconcile durable state before any retry or cleanup."""

    cases = (gate9.case_unknown_commit,)

    def __init__(self) -> None:
        super().__init__("CAT.commit_unknown")


class PurgeOwner(CatOp):
    """DROP TABLE ... PURGE deletes exactly the table's objects, nothing next to it."""

    def __init__(self) -> None:
        super().__init__("CAT.purge_owner")

    def surface_statements(self, state, args, actor) -> list[str]:
        return [f"DROP TABLE {self.table(state)} PURGE"]

    def prepare_surface(self, ctx, state, args, jars) -> dict:
        target, neighbour = self.table(state), self.table(state, "_neighbour")
        statements = []
        for t in (target, neighbour):
            statements += [f"DROP TABLE IF EXISTS {t}",
                           f"CREATE TABLE {t} ({SCHEMA_SQL}) USING iceberg{_fmt(state)}",
                           f"INSERT INTO {t} VALUES {_values(ROWS[:1])}",
                           f"INSERT INTO {t} VALUES {_values(ROWS[1:])}"]
        produced = sp.run_sql(ctx, jars, statements)
        mine = sp.list_prefix(ctx, f"{state.namespace}/{self.name()}/")
        theirs = sp.list_prefix(ctx, f"{state.namespace}/{self.name('_neighbour')}/")
        checks = {
            "fixture_sql": check(produced.ok, True, produced.ok),
            "target_has_data_and_metadata": check(
                any("/data/" in k for k in mine) and any("/metadata/" in k for k in mine),
                "data and metadata objects", len(mine)),
            "neighbour_shares_the_name_prefix": check(
                self.name("_neighbour").startswith(self.name()) and bool(theirs),
                "a neighbour whose name extends the target's", len(theirs),
                "a prefix-based delete would take it too"),
        }
        result = verdict(checks)
        if not result["match"]:
            raise FixtureInvalid(self.operation_id, result)
        return {"target_objects": mine, "neighbour_objects": theirs,
                "neighbour_pointer": sp.catalog_entry(
                    ctx, state.namespace, self.name("_neighbour")).get("metadata_location")}

    def verify_success(self, ctx, state, args, run, jars, prepared=None, mutate=False) -> dict:
        prepared = prepared or {}
        mine = sp.list_prefix(ctx, f"{state.namespace}/{self.name()}/")
        theirs = sp.list_prefix(ctx, f"{state.namespace}/{self.name('_neighbour')}/")
        target = sp.catalog_entry(ctx, state.namespace, self.name())
        neighbour = sp.catalog_entry(ctx, state.namespace, self.name("_neighbour"))
        checks = {
            "target_row_removed": check(target.get("exists") is False, False,
                                        target.get("exists")),
            "target_objects_deleted": check(
                mine == [] and not mutate, [], mine,
                "PURGE: the table's data, manifests and metadata are deleted (by whichever "
                "side owns the purge)"),
            "neighbour_objects_untouched": check(
                theirs == prepared.get("neighbour_objects"), len(prepared.get(
                    "neighbour_objects") or []), len(theirs)),
            "neighbour_row_untouched": check(
                neighbour.get("metadata_location") == prepared.get("neighbour_pointer"),
                prepared.get("neighbour_pointer"), neighbour.get("metadata_location")),
        }
        return verdict(checks, target_objects_before=len(prepared.get("target_objects") or []))


#: Every adapter this family provides. Discovered by `adapters/registry.py`.
#: CAT.multi_commit and CAT.credential_expiry have no adapter by disposition.
ADAPTERS = (
    ConfigDefaults(), EndpointDiscovery(), Pagination(), CachedReload(), Credentials(),
    CommitConflict(), CommitUnknown(), PurgeOwner(),
)
