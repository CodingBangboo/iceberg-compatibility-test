# ADR-0006 — Two independent catalog controls on the shared Postgres

- **Status:** accepted
- **Date:** 2026-12-16
- **Amends:** [ADR-0002](0002-catalog-server-and-backend.md) (catalog server and backend)
- Decision register: `DECISIONS.md` D2, T1a. Finding: `findings/README.md` F-01.

## Context

ADR-0002 chose `apache/iceberg-rest-fixture` per release as the catalog server actor,
because it is the implementation Apache ships with each release and so varies with the
server version axis exactly as required. That choice stands.

What it could not give us became visible in finding F-01. Client 1.10.1 against server
1.12.0 cannot read any metadata table; the request is rejected with `Suspicious Path
Character`. The investigation proved the *mechanism* — the client sends the REST spec's
default `%1F` namespace separator and Jetty 12.1.13, bundled in the newer fixture,
rejects it in a path — but could not settle the *attribution*. Two explanations fit the
same evidence:

1. an Iceberg REST **protocol** incompatibility between those releases, or
2. a property of the **Apache test fixture's embedded HTTP server**. The handover is
   explicit that the fixture "is a test implementation, not a proxy for all commercial
   catalogs".

The JDBC control already in the harness rules out a client defect by removing REST
entirely — and for precisely that reason it cannot separate (1) from (2). A catalog with
no HTTP layer says nothing about how a different HTTP layer behaves.

A second limitation applied to every cross-version cell: each one is **sequential**. The
server container is replaced between the two measurements, so "the server build differs"
and "something about the replacement differs" are not separated by the cell evidence
alone.

The user pointed out the way through both: *"you could have open two containers and
connect them to the same postgres."*

## Decision

Add two controls to the Compose stack, behind an opt-in `control` profile, both sharing
the stack's existing Postgres container and object store:

**`rest-b` — a second Apache fixture release.** Points at the *same* database and the
*same* warehouse as `rest`. One client then reads one table through two server releases
with nothing changing in between: no restart, no migration, identical bytes. Selected
with `render-env --server-b <release>`.

**`control-catalog` — a second REST implementation.** Lakekeeper 0.9.3 (Rust on
axum/hyper), digest-pinned, Postgres-backed so it runs on the same database server on
its own database. Chosen because it shares nothing with the fixture where it matters: a
behaviour present in both HTTP stacks is evidence about the protocol, and a behaviour
present in only one is evidence about that implementation.

**Both are supporting infrastructure, not version axes.** They are pinned in
`infra/infrastructure-pins.json` beside Spark and Postgres, and never enumerated in the
census. `scope.json#/system_under_test` declares exactly two axes; a third catalog in
the axes would silently inflate the 64-cell configuration grid and every coverage claim
resting on it. Guard tests assert the census stays at 64, that no axis pin mentions the
control, and that every control service carries `profiles: [control]`.

## Consequences

**T1a is resolved, and F-01 is re-scoped but not downgraded.** Lakekeeper advertises no
`namespace-separator` override, so client 1.10.1 sends it the identical `%1F` request —
and all six metadata tables read correctly. The rejection is therefore a property of the
HTTP layer in the Apache fixture build, not of the Iceberg REST protocol and not of the
old client sending something malformed.

The verdict stays `FAIL_COMPATIBILITY`. This is the important part of the decision: the
cell under test genuinely fails, and discovering *why* explains it rather than excusing
it. Verdict and attribution are now recorded as **separate fields**, because conflating
them is how a fixture artefact gets published as an Iceberg protocol break — or, just as
bad, how a real break gets explained away as "only the fixture". A guard test asserts
that resolving the attribution to the fixture never moves the verdict to a pass.

Note also what the control does **not** license. It is not a claim about Lakekeeper's own
Iceberg compatibility; it is a reference point for one request shape.

**The deliverable is unchanged by default.** `docker compose up` still starts the same
five services in the same Quickstart shape. The controls need
`COMPOSE_PROFILES=control`, and a guard test keeps them behind the profile.

**Cost.** One additional image to pull, one additional database on a container that
already exists, and multi-registry support in the digest resolver (the control is on
quay.io, everything else on Docker Hub). No new host, no new data store.

## Alternatives rejected

**Leave T1a blocked pending hardware.** This was the prior position and it was simply
wrong: the question needed a second process, not a second machine. Recording a blocker
that a few lines of Compose can clear overstates what is actually unavailable, which is
the mirror image of overstating what has been proven.

**Run the second implementation against its own Postgres.** More isolated, but it adds a
container for no analytical gain: the two catalogs own different databases already, and
the finding concerns the HTTP layer, not storage.

**Use a second implementation as a third version axis.** Rejected as out of scope and
actively harmful to the census. Catalog-implementation diversity is a different research
question from release-skew compatibility, and mixing them would make the 64-cell
obligation grid meaningless.

## Addendum — 2026-12-16: F-01's scope, corrected by review

The Context and Consequences above say client 1.10.1 "cannot read any metadata table"
and that Lakekeeper served "all six metadata tables". Six was what had been tested;
"any" was an extrapolation from the mechanism to the inventory's sixteen `META.*`
operations. After a review asked for the verdict to be restricted to the six, the other
ten were executed on the same four cells with the same controls, this ADR's two
included. All sixteen fail only on client 1.10.1 × server 1.12.0, and Lakekeeper serves
all sixteen over the identical `%1F` request. The decision is unchanged. What changed
is that the claim now rests on executing each operation, not on analogy. See
`findings/README.md` F-01.
