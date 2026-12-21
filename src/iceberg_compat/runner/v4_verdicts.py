"""Verdict classification: the one D9 classifier for every suite.

Written for the V4 experimental lane (the name is historical). Since Phase 4 open
item O1, gate-level ``runner/execute.py`` -- and with it every Phase 4 suite -- grades
through ``classify_step`` and ``fold`` here too, passing what its planner claimed
before execution (``claimed=``). The adopted-format registry is
``spec/expected_rejections/<family>.json``, loaded by ``expected_rejections.py`` into
the same ``Registry`` type, under the same rules as ``v4/V4-expected-rejections.json``.

Why this module exists
----------------------
Until this revision ``v4_slice`` mapped **every** rejection to
``BLOCKED_CAPABILITY_UNKNOWN``. The only failure it could issue was
``FAIL_CORRECTNESS``, for silently wrong rows. That collapsed four things the
Phase 2 specification keeps apart (``SCENARIO_SPECIFICATION.md`` section 3,
"Classification", and ``spec/phase2/correctness_verdicts.json``):

* ``PASS_EXPECTED_REJECTION`` -- "Precisely expected rejection type/semantics and no
  forbidden state mutation; not reported as supported";
* ``BLOCKED_CAPABILITY_UNKNOWN`` -- "Contract or probe insufficient; no conclusion
  about support";
* ``FAIL_UNSAFE_REJECTION`` -- "Rejection with forbidden committed mutation";
* ``INCONCLUSIVE_COMMIT`` -- "Durable commit status cannot be reconciled".

and it gave a draft format a blanket excuse: a documented, *adopted* contract (the
REST OpenAPI) could be violated and the case still read BLOCKED.

The rules, and where each comes from
------------------------------------
1. **An expectation must exist before execution.** The specification: "Compute the
   expected outcome independently before execution", "Expected behavior is derived
   from version-specific documented or reviewed contracts, not the observed
   implementation", and "Never treat unknown feature support as expected rejection
   automatically". So ``PASS_EXPECTED_REJECTION`` needs a matching entry in the
   committed registry ``v4/V4-expected-rejections.json``, loaded (and hashed) when
   the run starts, whose basis is an independent source -- a spec clause, an
   explicit guard in source at the frozen commit, or a V4-R01 audit entry. A basis of
   "we saw it fail" is refused by the loader.
2. **A rejection nobody predicted is not retroactively expected.** It stays
   ``BLOCKED_CAPABILITY_UNKNOWN`` -- the contract really was insufficient -- but it is
   no longer anonymous: it carries ``rejection_class`` so an *explicit*
   ``UnsupportedOperationException`` is distinguishable from an unexplained error,
   plus a ``candidate_expectation`` a reviewer can register for the next run. The
   historical result is never relabelled; a later run is.
3. **Any rejection must leave no forbidden mutation** (``GLOBAL.NO_COMMIT_ON_REJECTION``).
   A rejection that moved the catalog pointer or added a snapshot is
   ``FAIL_UNSAFE_REJECTION`` whether or not it was expected. If the state could not
   be established it is ``INCONCLUSIVE_COMMIT``, never a pass.
4. **An unknown commit is reconciled before it is classified.** A
   ``CommitStateUnknownException`` (or a 5xx on commit, which the REST spec defines
   as "the commit state is unknown") is ``INCONCLUSIVE_COMMIT`` until independent
   evidence decides COMMITTED / ABORTED. It is never ``BLOCKED``: blocked means "not
   executed", and this was executed.
5. **Draft status does not excuse a violated adopted contract.** When a documented
   contract is violated -- registered in ``CONTRACTS`` below with an exact citation --
   the verdict is ``FAIL_COMPATIBILITY``, even in the V4 lane. Draft status still
   decides what is *expected* of the table format; it does not suspend the REST
   protocol.

Nothing here is ever an aggregate pass. The ledger as a whole stays ``is_pass=False``.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path

PASS_SUPPORTED = "PASS_SUPPORTED"
PASS_EXPECTED_REJECTION = "PASS_EXPECTED_REJECTION"
FAIL_COMPATIBILITY = "FAIL_COMPATIBILITY"
FAIL_CORRECTNESS = "FAIL_CORRECTNESS"
FAIL_UNSAFE_REJECTION = "FAIL_UNSAFE_REJECTION"
INCONCLUSIVE_COMMIT = "INCONCLUSIVE_COMMIT"
INCONCLUSIVE_INFRA = "INCONCLUSIVE_INFRA"
BLOCKED_CAPABILITY_UNKNOWN = "BLOCKED_CAPABILITY_UNKNOWN"
BLOCKED_FIXTURE = "BLOCKED_FIXTURE"
NOT_RUN = "NOT_RUN"

#: Severity order for folding step verdicts into a case verdict. A failure always
#: wins; an unreconciled commit outranks "blocked", because the case did execute.
_SEVERITY = [
    FAIL_UNSAFE_REJECTION,
    FAIL_CORRECTNESS,
    FAIL_COMPATIBILITY,
    INCONCLUSIVE_COMMIT,
    INCONCLUSIVE_INFRA,
    BLOCKED_FIXTURE,
    BLOCKED_CAPABILITY_UNKNOWN,
    # A step that never ran outranks every pass: a case with an unexecuted suffix
    # did not complete and must not fold to PASS (found in Phase 4 reconciliation,
    # RL-0004; `execute.py` already treated it so).
    NOT_RUN,
    PASS_EXPECTED_REJECTION,
    PASS_SUPPORTED,
]

# Rejection classes: what kind of "no" this was. Recorded on every rejected step.
REJECTION_COMMIT_STATE_UNKNOWN = "COMMIT_STATE_UNKNOWN"
REJECTION_EXPLICIT_UNSUPPORTED = "EXPLICIT_UNSUPPORTED"
REJECTION_OTHER = "OTHER"

#: An expectation's basis must be independent of the run it grades.
ALLOWED_BASIS = {"spec_text", "explicit_guard_in_source", "feature_audit"}

REGISTRY_RELATIVE_PATH = "v4/V4-expected-rejections.json"

#: What a planner claimed before execution (``classify_step(claimed=...)``).
CLAIM_SUPPORTED = "supported"
CLAIM_REJECTION = "rejection"

# Reconciliation outcomes (same vocabulary as gate 9's `reconcile_commit`).
COMMITTED = "COMMITTED"
ABORTED = "ABORTED"
UNKNOWN = "UNKNOWN"


class RegistryError(Exception):
    """The expectation registry is malformed. Never silently treated as empty."""


@dataclass(frozen=True)
class Expectation:
    """One registered, pre-declared expected rejection."""

    id: str
    feature: str
    client: str
    server: str
    operations: tuple[str, ...]
    exception: str
    message: str
    basis_class: str
    basis: dict
    registered: dict
    #: Table formats the expectation covers; ``None`` means any. Only checked when
    #: the caller passes a format: the V4 slice grades format 4 only and never did,
    #: so its behaviour is unchanged; `execute.py` always passes one.
    table_formats: tuple[int, ...] | None = None
    #: Which registry file the entry came from, for provenance.
    source: str = REGISTRY_RELATIVE_PATH
    #: D20: binding scope. ``None`` covers every binding; otherwise the step's planner
    #: arguments must contain these values (e.g. a skip downgrade ``{"to": 1}``).
    args: tuple[tuple[str, object], ...] | None = None

    def applies(
        self, *, client: str, server: str, operation: str,
        table_format: int | None = None, args: dict | None = None,
    ) -> bool:
        return (
            _pin_matches(self.client, client)
            and _pin_matches(self.server, server)
            and operation in self.operations
            and (
                table_format is None
                or self.table_formats is None
                or table_format in self.table_formats
            )
            and (
                self.args is None or args is None
                or all(args.get(k) == v for k, v in self.args)
            )
        )

    def matches(self, messages: list[str]) -> bool:
        """Precisely the expected type AND message, as the spec requires -- of ONE
        exception (RL-0103, auditor A-05): the message must be on the line that names
        the type or continue it on the next two lines. Before Step 9 the two were
        independent substrings of all lines, so a generic type from one exception and
        the registered message from another matched."""
        for index, line in enumerate(messages):
            if self.exception not in line:
                continue
            if self.message in line or self.message in " ".join(messages[index:index + 3]):
                return True
        return False


@dataclass
class Registry:
    expectations: list[Expectation] = field(default_factory=list)
    sha256: str | None = None
    path: str = REGISTRY_RELATIVE_PATH

    def find(
        self, *, client: str, server: str, operation: str,
        table_format: int | None = None, args: dict | None = None,
    ) -> Expectation | None:
        """The applicable expectation; a binding-scoped entry (D20) wins over a
        general one when the step's arguments are known."""
        general = None
        for expectation in self.expectations:
            if not expectation.applies(client=client, server=server, operation=operation,
                                       table_format=table_format, args=args):
                continue
            if expectation.args is not None and args is not None:
                return expectation
            if expectation.args is None and general is None:
                general = expectation
            elif args is None and general is None:
                general = expectation
        return general


def _pin_matches(pattern: str, pin: str) -> bool:
    if pattern == "any":
        return True
    if pattern.endswith("*"):
        return pin.startswith(pattern[:-1])
    return pattern == pin


def load_registry(repo: Path) -> Registry:
    """Load and validate the committed expectation registry.

    Refuses any entry whose basis is not independent of execution. This is the
    mechanical half of "a rejection nobody predicted is not retroactively expected":
    the only way to create an expectation is to cite something that is not the
    observed rejection itself.
    """
    path = repo / REGISTRY_RELATIVE_PATH
    if not path.exists():
        return Registry(expectations=[], sha256=None)
    raw = path.read_bytes()
    data = json.loads(raw)
    expectations = []
    seen: set[str] = set()
    for entry in data.get("expectations") or []:
        for key in ("id", "feature", "scope", "expected_rejection", "basis", "registered"):
            if key not in entry:
                raise RegistryError(f"expectation {entry.get('id')!r} lacks {key!r}")
        if entry["id"] in seen:
            raise RegistryError(f"duplicate expectation id {entry['id']}")
        seen.add(entry["id"])
        basis = entry["basis"]
        if basis.get("class") not in ALLOWED_BASIS:
            raise RegistryError(
                f"{entry['id']}: basis class {basis.get('class')!r} is not independent "
                f"of execution; allowed: {sorted(ALLOWED_BASIS)}"
            )
        if basis["class"] == "explicit_guard_in_source" and not (
            basis.get("ref") and basis.get("path") and basis.get("line")
        ):
            raise RegistryError(f"{entry['id']}: a source guard needs ref, path and line")
        scope = entry["scope"]
        rejection = entry["expected_rejection"]
        if not rejection.get("exception") or not rejection.get("message"):
            raise RegistryError(f"{entry['id']}: expected exception and message required")
        expectations.append(
            Expectation(
                id=entry["id"],
                feature=entry["feature"],
                client=scope.get("client", "any"),
                server=scope.get("server", "any"),
                operations=tuple(scope.get("operations") or ()),
                exception=rejection["exception"],
                message=rejection["message"],
                basis_class=basis["class"],
                basis=basis,
                registered=entry["registered"],
            )
        )
    return Registry(expectations=expectations, sha256=hashlib.sha256(raw).hexdigest())


# --------------------------------------------------------------------------------
# Rejection taxonomy
# --------------------------------------------------------------------------------

_COMMIT_UNKNOWN_MARKERS = (
    "CommitStateUnknownException",
    "Cannot determine whether the commit was successful",
)
_EXPLICIT_UNSUPPORTED_MARKERS = (
    "UnsupportedOperationException",
    "not yet supported",
    "is not supported",
    "are not supported",
)


_MARKERS = (
    "Exception", "Caused by", "ERROR", "Unsupported", "Cannot ",
    "not supported", "Failed in", "message", "Error",
)
#: A Spark error-class line, e.g. ``[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column ...``.
#: spark-sql reports a SparkThrowable raised at analysis time (AnalysisException) as this
#: one line, with no JVM class name and none of ``_MARKERS``, so it was dropped and
#: every analysis-time rejection had an empty summary that no registered expectation
#: could match. MEASURED (Phase 4 Batch E, RL-E-004): ``SELECT no_such_column FROM wg.t``
#: on the pinned Spark 3.5.10 prints only that line.
_SPARK_ERROR_CLASS = re.compile(r"^\[[A-Z][A-Z0-9_]*(\.[A-Z][A-Z0-9_]*)*\] ")
#: How many error-class lines may be appended after the marker lines.
_MAX_ERROR_CLASS_LINES = 4


_EXECUTOR_LINE = re.compile(
    r"\b(Executor|TaskSetManager|DataWritingSparkTask|TaskContextImpl|Utils|"
    r"SparkHadoopUtil|TaskSchedulerImpl):\s")


def exception_summary(stderr: str) -> list[str]:
    """The exception MESSAGE lines, not the last N characters.

    A Java stack trace is mostly `\tat ...` frames, and the cause is at the TOP. Taking
    `stderr[-1500:]` therefore captured twenty frames of SparkSubmit plumbing and threw
    away the one line that said what went wrong -- which is exactly what happened to the
    first stateful-on-main failure.

    Spark error-class lines (RL-E-004) are APPENDED after the marker lines, never
    interleaved: the first part of the summary is byte-for-byte what it was before, so
    an existing summary can only gain lines at its end. An appended line carries none
    of the markers, so it cannot change `classify_rejection`.
    """
    lines = [line.strip() for line in stderr.splitlines()
             if line.strip() and not line.lstrip().startswith("at ")]
    keep = [line for line in lines if any(marker in line for marker in _MARKERS)]
    # RL-0103: executor-thread log lines (one per parallel task) used to fill the cap
    # before the driver's own exception; the driver's lines come first now.
    keep = ([line for line in keep if not _EXECUTOR_LINE.search(line)]
            + [line for line in keep if _EXECUTOR_LINE.search(line)])
    # Deduplicate while preserving order; Spark repeats the same cause several times.
    seen, out = set(), []
    for line in keep:
        if line not in seen:
            seen.add(line)
            out.append(line[:400])
    out = out[:12]
    extra: list[str] = []
    for line in lines:
        if _SPARK_ERROR_CLASS.match(line) and line not in seen and line[:400] not in extra:
            extra.append(line[:400])
    return out + extra[:_MAX_ERROR_CLASS_LINES]


def classify_rejection(messages: list[str]) -> str:
    """What kind of rejection the captured messages describe."""
    text = "\n".join(messages or [])
    if any(marker in text for marker in _COMMIT_UNKNOWN_MARKERS):
        return REJECTION_COMMIT_STATE_UNKNOWN
    if any(marker in text for marker in _EXPLICIT_UNSUPPORTED_MARKERS):
        return REJECTION_EXPLICIT_UNSUPPORTED
    return REJECTION_OTHER


#: Step 9 (RL-0092): failures of the execution environment, not of Iceberg. Each is
#: a message the JVM, the AWS SDK or Docker itself produces; none is an Iceberg or
#: catalog error message. A rejection carrying one is never graded as an Iceberg
#: outcome (an unexplained exception must not become FAIL_COMPATIBILITY).
_INFRA_MARKERS: tuple[tuple[str, str], ...] = (
    ("Error response from daemon", "docker daemon error"),
    ("No such container", "container missing"),
    ("OCI runtime exec failed", "docker exec failed"),
    ("java.lang.OutOfMemoryError", "JVM out of memory"),
    ("ClassNotFoundException: org.apache.iceberg", "client classpath broken"),
    ("NoClassDefFoundError: org/apache/iceberg", "client classpath broken"),
    ("java.net.ConnectException", "connection refused"),
    ("Connection refused", "connection refused"),
    ("java.net.UnknownHostException", "host not resolvable"),
    # RL-0155: the AWS SDK names it without the package ("Received an
    # UnknownHostException when attempting to interact with a service").
    ("Received an UnknownHostException", "host not resolvable"),
    ("java.net.SocketTimeoutException", "socket timeout"),
    ("Unable to execute HTTP request", "object store / HTTP transport failure"),
    ("No space left on device", "disk full"),
    # Phase 4.5 (RL-0128): infra/compose/spark/stream_driver.py STREAM_TIMEOUT_MARKER.
    ("HARNESS_STREAM_TIMEOUT", "streaming query did not terminate within the timeout"),
    # Phase 4.5 (RL-0129): infra/compose/spark/session_server.py RENDER_FAILURE_MARKER.
    ("HARNESS_POOL_RENDER_FAILED", "pooled session could not render the result"),
)
#: docker exec / shell exit codes that mean the client process did not run to an
#: answer of its own: 125 docker failed, 126/127 not executable / not found,
#: 137 SIGKILL (OOM killer), 143 SIGTERM.
INFRA_EXIT_CODES = frozenset({125, 126, 127, 137, 143})


def infrastructure_failure(messages: list[str] | None,
                           returncode: int | None = None) -> str | None:
    """The environment failure the captured output shows, or None."""
    if returncode in INFRA_EXIT_CODES:
        return f"client process exit code {returncode}"
    text = "\n".join(messages or [])
    for marker, label in _INFRA_MARKERS:
        if marker in text:
            return f"{label} ({marker})"
    return None


def read_failure_is_iceberg(stderr: str, returncode: int | None = None) -> bool:
    """RL-0093: did an oracle's read fail with an answer from Iceberg itself?

    True only when the client ran to an Iceberg exception and no environment
    signature is present: then "the table this operation produced cannot be read" is
    an observation about Iceberg. Anything else (no output, Spark-side failure,
    transport, Docker) means the oracle's source was unreadable: not established.
    """
    messages = exception_summary(stderr or "")
    if infrastructure_failure(messages + (stderr or "").splitlines()[-200:], returncode):
        return False
    return any("org.apache.iceberg" in line for line in messages)


def _first_cause(messages: list[str]) -> str:
    """The line that says why. The client's own complaint about an unparseable
    error body ("Cannot parse missing field: error") is a symptom, not the cause."""
    messages = messages or []
    for marker in ("CommitStateUnknownException", "UnsupportedOperationException"):
        for line in messages:
            if marker in line:
                return line
    for line in messages:
        if ("Exception" in line and "SparkSQLDriver" not in line
                and "missing field: error" not in line):
            return line
    return (messages or ["no message captured"])[0]


# --------------------------------------------------------------------------------
# Documented contracts that a V4 case can violate
# --------------------------------------------------------------------------------

#: Adopted contracts, with exact citations at the refs that bind each party. The
#: OpenAPI file was fetched at both the newest stable tag (what server 1.12.0
#: implements) and the frozen main commit; the cited clauses are identical in both.
CONTRACTS: dict[str, dict] = {
    "REST.BAD_REQUEST_IS_400": {
        "document": "open-api/rest-catalog-open-api.yaml",
        "status": "adopted (REST catalog API; not part of the draft table format)",
        "clauses": [
            {
                "ref": "apache-iceberg-1.12.0",
                "lines": "5894-5897",
                "text": "BadRequestErrorResponse: Indicates a bad request error. It could "
                        "be caused by an unexpected request body format or other forms "
                        "of request validation failure, such as invalid json.",
            },
            {
                "ref": "apache-iceberg-1.12.0",
                "lines": "1132-1133 (updateTable), 1569-1570 (commitTransaction)",
                "text": "Server implementations are required to fail with a 400 status "
                        "code if any unknown updates or requirements are received.",
            },
            {
                "ref": "apache-iceberg-1.12.0",
                "lines": "1181",
                "text": "500: An unknown server-side problem occurred; the commit state "
                        "is unknown.",
            },
            {
                "ref": "apache-iceberg-1.12.0",
                "lines": "4911-4919",
                "text": "IcebergErrorResponse: JSON wrapper for all error responses "
                        "(non-2xx); required: error",
            },
            {
                "ref": "3c9c63e64aea7c51fc8d824cf27e14a312fccba6",
                "lines": "5976-5979, 1184-1185, 1233, 4976-4984",
                "text": "the same four clauses, verbatim, at the frozen main commit",
            },
        ],
        "verdict_rationale": (
            "FAIL_COMPATIBILITY, not FAIL_UNSAFE_REJECTION. FAIL_UNSAFE_REJECTION is "
            "'Rejection with forbidden committed mutation, destructive cleanup or "
            "corruption' (SCENARIO_SPECIFICATION.md section 3); reconciliation proves "
            "none occurred -- pointer and snapshots unchanged, no object removed -- and "
            "GLOBAL.NO_COMMIT_ON_REJECTION expressly allows unreferenced files to "
            "remain. What failed is the cell: two valid same-version baselines, and a "
            "skewed combination in which the server answers with a response the "
            "adopted contract defines as 'commit state unknown', so a caller cannot "
            "learn the outcome. Same verdict/attribution split as finding F-01"
        ),
        "attribution": (
            "Apache REST fixture request handling (RESTCatalogServlet parses the body "
            "before the exception mapping), present in fixtures 1.10.1, 1.12.0 and "
            "pinned main per the client-free probe -- a server conformance defect, not "
            "the draft table format and not version skew; version skew is only what "
            "makes a real client send an unparseable body"
        ),
        "violated_when": (
            "the server deterministically fails to parse or validate a commit request "
            "body -- it never reached the commit -- and answers 5xx instead of 400. "
            "A 5xx on a commit route tells the client the commit state is unknown, so "
            "a request that could not have committed is reported as possibly committed"
        ),
    },
}

#: Server-side messages that mean "I could not parse/validate your request body".
#: Each was MEASURED against fixture 1.12.0 by the client-free probe
#: (`rest_contract_probe`), not guessed. Anchored to the server's quoted
#: ``"message"`` field on purpose: the Java client logs its OWN parse failure
#: ("Cannot parse missing field: error") when the server's error body is not an
#: IcebergErrorResponse, and that line must not be mistaken for the server's.
_REQUEST_PARSE_FAILURE = re.compile(
    r'"message"\s*:\s*"[^"]*('
    r"Cannot parse missing (list|field|string|long|int)"
    r"|Cannot parse to an? \w+ value"
    r"|Cannot convert metadata update action"
    r")"
)
_SERVER_5XX = re.compile(r"(Service failed: 5\d\d|ServiceFailureException)")
#: The client's own report that the error body was not an IcebergErrorResponse.
_ERROR_BODY_NOT_ICEBERG = "Unable to parse error response"


def rest_contract_violations(messages: list[str], reconciliation: dict | None) -> list[dict]:
    """Evaluate REST.BAD_REQUEST_IS_400 against one rejected step.

    Requires all three, each independently evidenced:

    * the server answered 5xx (from the client's captured error);
    * the server's own message is a request-body parse/validation failure;
    * reconciliation, from catalog + storage, shows the commit was ABORTED -- so the
      request genuinely did not commit and the "state unknown" signal was false.

    Without the third, a 5xx is exactly what the contract permits for a genuinely
    unknown outcome, and nothing is claimed.
    """
    text = "\n".join(messages or [])
    if not (_SERVER_5XX.search(text) and _REQUEST_PARSE_FAILURE.search(text)):
        return []
    if not reconciliation or reconciliation.get("outcome") != ABORTED:
        return []
    parse_line = next(
        (line for line in messages if _REQUEST_PARSE_FAILURE.search(line)), ""
    )
    return [{
        "contract": "REST.BAD_REQUEST_IS_400",
        **CONTRACTS["REST.BAD_REQUEST_IS_400"],
        "observed": {
            "server_message": parse_line[:300],
            "reconciled_outcome": ABORTED,
            # Secondary: the 5xx body was not even an IcebergErrorResponse, which
            # the same document requires for every non-2xx response.
            "client_could_not_parse_error_body": _ERROR_BODY_NOT_ICEBERG in text,
        },
    }]


#: The fixture's HTML error page carries the exception in <title>; a server-side
#: parse/validation failure of the request body, as the probe MEASURED it.
_HTTP_PARSE_FAILURE = re.compile(
    r"(Cannot parse|Cannot convert metadata update action|Cannot parse missing|"
    r"Invalid (json|JSON)|Unrecognized field)"
)


def grade_rest_contract_http(
    *, status: int, body: str, content_type: str | None,
    reconciliation: dict | None, mutation: dict | None,
) -> dict:
    """Grade a deliberately invalid REST request against REST.BAD_REQUEST_IS_400.

    For a client-free probe the request body is invalid **by construction**, so any
    answer other than a 400 carrying an ``IcebergErrorResponse`` violates the
    contract; there is no need to infer from a client's log what the server saw.
    The no-forbidden-mutation evidence is the same as for every rejection: the
    authoritative catalog row, metadata.json and an object listing.
    """
    try:
        parsed = json.loads(body)
        iceberg_body = isinstance(parsed, dict) and isinstance(parsed.get("error"), dict)
    except (ValueError, TypeError):
        iceberg_body = False
    out: dict = {
        "contract": "REST.BAD_REQUEST_IS_400",
        "http_status": status,
        "content_type": content_type,
        "body_is_iceberg_error_response": iceberg_body,
        "server_parse_failure_evident": bool(_HTTP_PARSE_FAILURE.search(body or "")),
        "reconciliation": reconciliation,
        "mutation": mutation,
    }
    if mutation is None or mutation.get("mutated") is None:
        out.update(verdict=INCONCLUSIVE_COMMIT, reason=(
            "the no-forbidden-mutation check could not be established; not graded"))
        return out
    if mutation["mutated"]:
        out.update(verdict=FAIL_UNSAFE_REJECTION if status >= 400 else FAIL_COMPATIBILITY,
                   reason="an invalid request changed committed state")
        return out
    if status == 400 and iceberg_body:
        out.update(verdict=PASS_SUPPORTED, reason=(
            "the server answered the invalid request with 400 and an "
            "IcebergErrorResponse, as REST.BAD_REQUEST_IS_400 requires; nothing "
            "committed. This is conformance of the server's error semantics, not "
            "support for any table feature"))
        return out
    clause = (
        "a 5xx, which the contract defines as 'commit state unknown', for a request "
        "that could not have committed" if status >= 500 else
        f"HTTP {status}" + ("" if iceberg_body else " without an IcebergErrorResponse body")
    )
    out.update(
        verdict=FAIL_COMPATIBILITY,
        contract_violations=[{
            "contract": "REST.BAD_REQUEST_IS_400",
            **CONTRACTS["REST.BAD_REQUEST_IS_400"],
            "observed": {
                "http_status": status, "content_type": content_type,
                "body_is_iceberg_error_response": iceberg_body,
                "reconciled_outcome": (reconciliation or {}).get("outcome"),
            },
        }],
        reason=(
            f"invalid request body answered with {clause}; nothing committed. "
            "FAIL_COMPATIBILITY, not FAIL_UNSAFE_REJECTION: no forbidden mutation "
            "occurred (see CONTRACTS verdict_rationale)"),
    )
    return out


# --------------------------------------------------------------------------------
# Step classification
# --------------------------------------------------------------------------------

def classify_step(
    *,
    operation: str,
    client: str,
    server: str,
    succeeded: bool,
    messages: list[str] | None,
    registry: Registry,
    data_correct: bool | None = None,
    mutation: dict | None = None,
    reconciliation: dict | None = None,
    table_format: int | None = None,
    claimed: str | None = None,
    args: dict | None = None,
    infra: dict | None = None,
    claim_basis: str | None = None,
) -> dict:
    """Classify one graded operation.

    ``infra`` (RL-0092) is the executor's check of the environment after a rejected
    step: ``{"signature": str | None, "alive": bool | None, ...}``. A rejection with an
    environment signature, or after which the stack is not alive, is
    INCONCLUSIVE_INFRA whatever the claim: it says nothing about Iceberg.

    ``mutation`` is the forbidden-mutation check for a rejected step:
    ``{"mutated": bool | None, ...}`` where ``None`` means it could not be
    established. ``reconciliation`` is the unknown-commit outcome, required to move
    a COMMIT_STATE_UNKNOWN rejection out of INCONCLUSIVE_COMMIT.

    ``claimed`` is what the planner's capability decision said *before* execution,
    for executors that have one (gate-level `execute.py`, Phase 4 suites):

    * ``None`` -- no claim (the V4 slice). Behaviour is exactly the original D9 rule.
    * ``CLAIM_SUPPORTED`` -- evidence-backed SUPPORTED. A rejection then contradicts
      recorded evidence and is ``FAIL_COMPATIBILITY`` (after the same mutation,
      unknown-commit and contract checks), not "contract insufficient".
    * ``CLAIM_REJECTION`` -- the planner expected a rejection (a structural
      EXPECTED_NEGATIVE or KNOWN_UNSUPPORTED). This is admission metadata only: it
      never by itself yields ``PASS_EXPECTED_REJECTION``, which still needs a
      registry entry. A success instead is capability-ledger drift, as for a
      registered expectation.
    """
    if claimed not in (None, CLAIM_SUPPORTED, CLAIM_REJECTION):
        raise ValueError(f"unknown claim {claimed!r}")
    messages = list(messages or [])
    expectation = registry.find(client=client, server=server, operation=operation,
                                table_format=table_format, args=args)
    out: dict = {
        "operation": operation,
        # RL-0069: the table format AT the operation (evidence is keyed by it).
        "table_format": table_format,
        "expectation_id": expectation.id if expectation else None,
        "registry_sha256": registry.sha256,
    }
    if claimed is not None:
        out["claimed"] = claimed

    if succeeded:
        if data_correct is False:
            out.update(verdict=FAIL_CORRECTNESS, reason=(
                "the operation reported success but the independent data oracle "
                "disagrees: silently wrong results"))
            return out
        if data_correct is None and expectation is None and claimed != CLAIM_REJECTION:
            raise ValueError(f"{operation}: a successful step needs a data oracle")
        if expectation is None and claimed == CLAIM_REJECTION:
            out.update(verdict=BLOCKED_CAPABILITY_UNKNOWN,
                       rejection_class=None,
                       drift="KNOWN_UNSUPPORTED_DID_NOT_REJECT",
                       data_verified=data_correct,
                       reason=(
                           "the planner expected a rejection (capability evidence said "
                           "known-unsupported or the variant is a structural negative) "
                           "but the operation succeeded"
                           + (" with correct data" if data_correct else
                              "; its effect has no success model to verify against")
                           + ": capability-ledger drift; update the evidence before "
                           "grading"))
            return out
        if expectation is not None:
            # "A known unsupported behavior that unexpectedly succeeds may indicate
            # capability ledger drift; verify correctness and update evidence before
            # grading." -- not graded as a pass or a failure until the ledger is fixed.
            out.update(verdict=BLOCKED_CAPABILITY_UNKNOWN,
                       rejection_class=None,
                       drift="EXPECTED_REJECTION_DID_NOT_OCCUR",
                       data_verified=data_correct,
                       reason=(
                           f"{expectation.id} predicted a rejection but the operation "
                           "succeeded with correct data: capability-ledger drift; update "
                           "the evidence before grading"))
            return out
        out.update(verdict=PASS_SUPPORTED, reason="succeeded and the data oracle agrees")
        return out

    rejection_class = classify_rejection(messages)
    out["rejection_class"] = rejection_class
    out["cause"] = _first_cause(messages)

    if rejection_class == REJECTION_COMMIT_STATE_UNKNOWN:
        outcome = (reconciliation or {}).get("outcome")
        out["reconciliation"] = reconciliation
        if outcome not in (COMMITTED, ABORTED):
            out.update(verdict=INCONCLUSIVE_COMMIT, reason=(
                "the client reported the commit state as unknown and independent "
                "reconciliation did not establish an outcome; artifacts preserved"))
            return out
        if outcome == COMMITTED:
            if data_correct is None:
                out.update(verdict=INCONCLUSIVE_COMMIT, reason=(
                    "reconciled COMMITTED although the client was told the state was "
                    "unknown; committed data not yet verified"))
                return out
            out.update(
                verdict=FAIL_CORRECTNESS if not data_correct else FAIL_COMPATIBILITY,
                reason=(
                    "the write committed while the client was told the commit state "
                    "was unknown; a caller following the client's advice to clean up "
                    "orphan files could delete live data"))
            return out
        # ABORTED: the outcome is known now. Fall through and classify the rejection,
        # with the reconciliation standing in as the no-mutation evidence.
        mutation = mutation or {
            "mutated": False, "source": "reconciliation", "detail": reconciliation,
        }

    if infra is not None and (infra.get("signature") or infra.get("alive") is False):
        out.update(verdict=INCONCLUSIVE_INFRA, infra=infra, mutation=mutation, reason=(
            "the step failed in the execution environment, not with an Iceberg answer: "
            + (infra.get("signature") or "the stack was not alive after the step")
            + ("; committed state CHANGED, so the operation may have applied before "
               "the failure" if (mutation or {}).get("mutated") else "")
            + ". Not graded; evidence preserved (if the request itself brought the "
            "server down, that is found by replay, not assumed)"))
        return out

    if mutation is None or mutation.get("mutated") is None:
        out.update(verdict=INCONCLUSIVE_COMMIT, mutation=mutation, reason=(
            "the operation was rejected but the no-forbidden-mutation check could not "
            "be established; a rejection is not graded without it"))
        return out
    out["mutation"] = mutation
    if mutation["mutated"]:
        out.update(verdict=FAIL_UNSAFE_REJECTION, reason=(
            "rejected, yet committed state changed (GLOBAL.NO_COMMIT_ON_REJECTION)"))
        return out

    violations = rest_contract_violations(messages, reconciliation)
    if violations:
        out.update(verdict=FAIL_COMPATIBILITY, contract_violations=violations, reason=(
            "a documented, adopted contract was violated: "
            + "; ".join(v["contract"] for v in violations)))
        return out

    if expectation is not None:
        if expectation.matches(messages):
            out.update(verdict=PASS_EXPECTED_REJECTION, reason=(
                f"rejected exactly as {expectation.id} predicted before execution "
                f"({expectation.exception}: {expectation.message}) with no committed "
                "change. This does NOT establish feature support"))
            return out
        out.update(verdict=BLOCKED_CAPABILITY_UNKNOWN, drift="EXPECTATION_MISMATCH",
                   reason=(
                       f"rejected, but not with the type/message {expectation.id} "
                       "predicted; a rejection is only 'expected' when it is precisely "
                       "the expected one"))
        return out

    if claimed == CLAIM_SUPPORTED:
        if claim_basis is not None:
            out["claim_basis"] = claim_basis or "adapter documentation claim"
        if claim_basis == "measured" and any("[PARSE_SYNTAX_ERROR]" in m
                                             or "ParseException" in m for m in messages):
            # RL-0105: this client parsed this cell's statement when it was measured;
            # its own parser rejecting it now means the statement is not the one the
            # baseline ran -- a malformed test, not an Iceberg outcome.
            out.update(verdict=BLOCKED_CAPABILITY_UNKNOWN,
                       observed="HARNESS_STATEMENT_REJECTED_BY_PARSER", reason=(
                           "the client's SQL parser rejected the statement in a cell "
                           "whose measured baseline it parsed: the harness's statement "
                           "is malformed (harness defect), not an Iceberg result"))
            return out
        if claim_basis is not None and claim_basis != "measured":
            # RL-0104 (auditor F-01): a documentation claim is no baseline. Without a
            # measured PASS of this exact cell nothing shows the harness's own
            # statement is sound, so the rejection is not attributed to Iceberg.
            out.update(verdict=BLOCKED_CAPABILITY_UNKNOWN,
                       observed="REJECTED_UNDER_UNMEASURED_CLAIM", reason=(
                           "rejected although the adapter's documentation claim said "
                           "SUPPORTED; with no measured baseline for this cell the "
                           "rejection is not attributed (needs a baseline control)"))
            return out
        out.update(verdict=FAIL_COMPATIBILITY, reason=(
            "rejected although measured capability evidence (a PASS of this exact "
            "client, server and format) said SUPPORTED; no forbidden mutation"
            if claim_basis == "measured" else
            "rejected although recorded capability evidence said SUPPORTED for this "
            "client, server and format; no forbidden mutation"))
        return out

    if rejection_class == REJECTION_EXPLICIT_UNSUPPORTED:
        out.update(
            verdict=BLOCKED_CAPABILITY_UNKNOWN,
            observed="EXPLICIT_UNSUPPORTED_NOT_PREDECLARED",
            candidate_expectation={
                "operation": operation, "client": client, "server": server,
                "message": out["cause"][:300],
                "note": "register with an independent basis BEFORE a rerun; this run "
                        "stays BLOCKED",
            },
            reason=(
                "an explicit 'unsupported' rejection with no forbidden mutation, but no "
                "expectation was registered before execution, so it is not "
                "retroactively expected"))
        return out

    out.update(verdict=BLOCKED_CAPABILITY_UNKNOWN, observed="UNEXPLAINED_REJECTION",
               reason="rejected for a reason no contract or expectation covers")
    return out


def fold(verdicts: list[str]) -> str:
    """Fold step verdicts into one case verdict, most severe first.

    A case that contains an expected rejection is never reported as supported, and a
    case with a step that never ran never folds to a pass. Since Phase 4 (open item
    O1) gate-level `execute.py` folds with this function too; before that it folded a
    mix of PASS_SUPPORTED and PASS_EXPECTED_REJECTION into PASS_SUPPORTED.
    """
    # RL-0117 (auditor F-11): an unknown verdict string (a typo) used to be dropped,
    # so the case could fold to a pass. NOT_APPLICABLE means the step did not run.
    unknown = [v for v in verdicts if v not in _SEVERITY and v != "NOT_APPLICABLE"]
    if unknown:
        raise ValueError(f"unknown step verdict(s) {unknown}; not a canonical verdict")
    verdicts = [NOT_RUN if v == "NOT_APPLICABLE" else v for v in verdicts]
    graded = [v for v in verdicts if v in _SEVERITY]
    if not graded:
        return NOT_RUN if verdicts else INCONCLUSIVE_INFRA
    return min(graded, key=_SEVERITY.index)
