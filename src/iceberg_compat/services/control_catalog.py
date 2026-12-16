"""The second REST catalog implementation, used only as a control.

Why this exists
---------------
Finding F-01 reproduced an old-client/new-server metadata-table rejection against the
Apache REST fixture. Three explanations fitted that evidence equally well, and the
harness could only separate two of them:

1. a genuine Iceberg REST **protocol** incompatibility;
2. a property of the **Apache test fixture** -- the handover is explicit that it "is a
   test implementation, not a proxy for all commercial catalogs";
3. a harness defect.

The JDBC control rules out (3) by removing REST entirely, but for exactly that reason
it says nothing about (1) versus (2): a catalog with no HTTP layer cannot tell us how a
*different* HTTP layer behaves. Separating (1) from (2) needs a second, independent
REST implementation answering the identical request.

Lakekeeper is used because it shares nothing with the fixture where it matters: it is
Rust on axum/hyper rather than Java on Jetty, so an HTTP-layer behaviour common to both
is strong evidence about the protocol, and a behaviour present in only one is strong
evidence about that implementation. It is Postgres-backed, so it runs against the same
``catalog-db`` container on its own database and adds no new infrastructure.

What it is not
--------------
**Not a version axis.** ``scope.json#/system_under_test`` declares exactly two axes.
This catalog is pinned under ``supporting_infrastructure`` alongside Spark and
Postgres, is started only under the ``control`` Compose profile, and is never
enumerated in the client x server census. ``test_honesty_guards.py`` asserts that.

It is also not a claim about Lakekeeper's own Iceberg compatibility. It is a reference
point for one question: does an independent REST server accept the request the Apache
fixture rejected?
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request

#: Lakekeeper serves the Iceberg REST API under this prefix, not at the root.
REST_PREFIX = "/catalog"
WAREHOUSE = "compat"
_TIMEOUT = 30


class ControlCatalogError(Exception):
    """The control could not be established. Never silently downgraded to a pass."""


def _request(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, str]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()
    except urllib.error.URLError as exc:
        raise ControlCatalogError(f"{url} unreachable: {exc.reason}") from exc


def base_url(port: str | int = 8183) -> str:
    return f"http://localhost:{port}"


def wait_healthy(port: str | int = 8183, attempts: int = 30) -> dict:
    """Block until the control catalog reports healthy, or say why it did not."""
    last = ""
    for _ in range(attempts):
        try:
            status, body = _request(f"{base_url(port)}/health")
            if status == 200 and json.loads(body).get("health") == "ok":
                return {"healthy": True, "detail": json.loads(body)}
            last = f"HTTP {status}: {body[:200]}"
        except ControlCatalogError as exc:
            last = str(exc)
        time.sleep(2)
    raise ControlCatalogError(f"control catalog never became healthy: {last}")


def ensure_ready(
    port: str | int = 8183,
    *,
    s3_endpoint: str = "http://object-store:9000",
    bucket: str = "warehouse",
    access_key: str = "admin",
    secret_key: str = "password",
    region: str = "us-east-1",
) -> dict:
    """Bootstrap the control catalog and give it a warehouse. Idempotent.

    Returns the connection details a Spark client needs, plus the evidence that each
    step actually happened, so a silently half-configured control cannot be mistaken
    for a working one.
    """
    evidence: dict = {"implementation": "lakekeeper (Rust, axum/hyper)", "steps": []}
    evidence["health"] = wait_healthy(port)

    status, body = _request(
        f"{base_url(port)}/management/v1/bootstrap",
        "POST",
        {"accept-terms-of-use": True},
    )
    # 204 on the first call. A later call returns 400 "CatalogAlreadyBootstrapped",
    # which is MEASURED, not assumed -- an earlier draft of this also accepted 500,
    # which would have let a genuinely broken control proceed as though it were merely
    # already set up. Both outcomes are recorded distinctly rather than collapsed.
    already = status in (400, 409) and "already" in body.lower()
    evidence["steps"].append({
        "step": "bootstrap",
        "http_status": status,
        "already_bootstrapped": already,
        "response": body[:200],
    })
    if status != 204 and not already:
        raise ControlCatalogError(f"bootstrap failed: HTTP {status}: {body[:300]}")

    status, body = _request(f"{base_url(port)}/management/v1/warehouse")
    existing = []
    if status == 200:
        existing = [w.get("name") for w in (json.loads(body).get("warehouses") or [])]
    evidence["steps"].append(
        {"step": "list_warehouses", "http_status": status, "existing": existing}
    )

    if WAREHOUSE not in existing:
        status, body = _request(
            f"{base_url(port)}/management/v1/warehouse",
            "POST",
            {
                "warehouse-name": WAREHOUSE,
                "storage-profile": {
                    "type": "s3",
                    "bucket": bucket,
                    # Its own prefix in the SHARED bucket, so the control writes real
                    # objects to the same object store without colliding with the
                    # tables the Apache fixture owns.
                    "key-prefix": "lakekeeper",
                    "endpoint": s3_endpoint,
                    "region": region,
                    "path-style-access": True,
                    "flavor": "s3-compat",
                    "sts-enabled": False,
                },
                "storage-credential": {
                    "type": "s3",
                    "credential-type": "access-key",
                    "aws-access-key-id": access_key,
                    "aws-secret-access-key": secret_key,
                },
            },
        )
        evidence["steps"].append(
            {"step": "create_warehouse", "http_status": status,
             "created": status in (200, 201)}
        )
        if status not in (200, 201):
            raise ControlCatalogError(
                f"could not create the control warehouse: HTTP {status}: {body[:300]}"
            )

    status, body = _request(f"{base_url(port)}/catalog/v1/config?warehouse={WAREHOUSE}")
    config = json.loads(body) if status == 200 else {}
    evidence["advertised_config"] = {
        "http_status": status,
        "overrides": config.get("overrides"),
        "defaults": config.get("defaults"),
        # Decisive for interpreting any result from this control. The Apache 1.12.0
        # fixture advertises `namespace-separator: %2E`, which is how a NEW client
        # avoids sending %1F at all. If this catalog advertised the same override the
        # control would be worthless, because the client would never send the request
        # whose handling is in question.
        "namespace_separator": (config.get("overrides") or {}).get("namespace-separator"),
    }
    if evidence["advertised_config"]["namespace_separator"] is not None:
        evidence["control_validity_warning"] = (
            "This catalog advertises a namespace-separator override, so a client "
            "honouring it will NOT send the spec default %1F. Any comparison with the "
            "Apache fixture would then be between two different requests."
        )

    # Container-internal address: Spark reaches it by Compose service name.
    evidence["rest_uri"] = f"http://control-catalog:8181{REST_PREFIX}"
    evidence["warehouse"] = WAREHOUSE
    evidence["prefix_from_config"] = (config.get("defaults") or {}).get("prefix")
    return evidence
