# Corrections to the research package

The research package in `docs/iceberg_compatibility_research_v0.6/` is the authoritative
input to this framework and is normally **read, never edited**. This file is the record
of every exception: what was changed, on whose authority, and what evidence forced it.

A correction is only made when the package specifies something that **cannot be
executed as written**. A recipe we merely found inconvenient is not corrected — it is
worked around, and the workaround is recorded as an assumption in
`DECISIONS.md`.

Nothing here changes an operation id, a test id, a fixture id, a scenario id, or any
count. If a correction would change one of those, it is not a correction; it is a scope
change, and it goes to the user as a question instead.

---

## C1 — `fixtures.json` `namespace` recipe: `owner=test` → `purpose=test`

| | |
|---|---|
| **Date** | 2026-12-15 |
| **Authority** | User, explicitly: Q1 correction authorized |
| **Decision** | `DECISIONS.md` D1 (user-approved) |
| **Files** | `phase1/fixtures.json` (source), `handover/phase1/fixtures.json` (mirror), `spec/phase1/fixtures.json` (imported mirror), `handover/MACHINE_READABLE_INDEX.json`, `spec/PROVENANCE.json` |
| **sha256 before** | `4100fe92fcaeb4cb6b808d30fc9082c6ca46d52551098dd379ef09b99deda154` |
| **sha256 after** | `b92ab7db09e90ec10329339eabf0352dca46353c4571b31fbd0683d87e517796` |

### Before

```
Create namespace n with owner=test; no table.
```

### After

```
Create namespace n with purpose=test; no table.
```

### Why

MEASURED on client 1.10.1. Spark reserves `owner` as a namespace property and refuses
to let a user set it:

```
[UNSUPPORTED_FEATURE.SET_NAMESPACE_PROPERTY] owner is a reserved namespace property,
it will be set to the current user
```

The recipe is therefore **unexecutable as written** through the Spark client, which is
this framework's only client actor. It is not a case of the operation failing and that
failure being the finding: the fixture cannot be *built*, so the 29 operations that
depend on it could never reach their actual subject.

This is a **fixture limitation, not an Iceberg compatibility failure**, and it was
deliberately not recorded as one. The rejection comes from Spark's own namespace-property
validation, is identical on every client release tested, and has nothing to do with
either version axis.

### Why `purpose`

The property under test is "a namespace carrying a user-set property survives a
component replacement". Any non-reserved key demonstrates that identically. `purpose`
was already in use for exactly this reason under assumption A2, so the correction brings
the package in line with what the harness had to do anyway, rather than inventing a
third convention.

### The 29-record audit

All 29 records with `preconditions.fixture_id == "namespace"` were inspected
individually, as instructed, not sampled:

| Family | Records | Use of the namespace |
|---|---|---|
| `NS.*` | `create_if_exists`, `create_duplicate`, `nested`, `load`, `set`, `unset`, `drop_empty` | namespace lifecycle and generic property get/set |
| `TABLE.*` | `create_empty`, `create_partitioned`, `create_location`, `create_properties`, `ctas`, `ctas_failure`, `create_or_replace_missing`, `drop_missing_guard` | a container to create tables in |
| `PART.*` | `create_identity`, `create_year`, `create_month`, `create_day`, `create_hour`, `create_bucket`, `create_truncate`, `invalid_transform` | a container to create partitioned tables in |
| `FORMAT.*` | `create_v1`, `create_v2`, `create_v3` | a container to create format-pinned tables in |
| other | `WRITE.df_create`, `CAT.config_defaults`, `TYPE.case_collision` | a container |

**None of the 29 references ownership, principals, permissions, credentials or ACLs.**
Every one uses the namespace as a generic property carrier or simply as a container, so
the generic-property correction applies cleanly to all of them.

### The ownership carve-out, checked rather than assumed

The instruction was to "preserve actual ownership semantics where relevant", so the
inventory was searched for operations whose subject *is* ownership. Two exist:

- `TABLE.purge` — "Catalog entry removed; deletion follows negotiated purge ownership"
- `CAT.purge_owner` — "Negotiate client/server purge ownership"

Both concern **purge ownership** — whether the client or the server deletes the
objects — which is an unrelated concept to the `owner` namespace property, and both use
`fixture_id = base`, not `namespace`. They are untouched by this correction.

So this correction removes no ownership coverage. There was never any
`owner`-property-semantics coverage in the inventory to remove: no operation asserted
anything about what setting `owner` does, which is consistent with `owner` being
unsettable through Spark in the first place.

### What this correction does *not* do

- It does not change the fixture id (`namespace`), so all 29 dependent operation
  records keep their `preconditions.fixture_id` binding and their own ids. Verified:
  29 records before, 29 after, same ids.
- It does not change the fixture count (37 before, 37 after).
- It does not touch the `namespaces` recipe, which does not set `owner`.
- It does not make any blocked obligation executable except the ones blocked *solely*
  by this recipe. Capability evidence is unaffected.

### Verification

All three copies were confirmed byte-identical **before** any edit, so the correction
could not paper over a pre-existing divergence. After the edit:

- `validate_package.py` — 14/14 PASS, including "23 active JSON/CSV handover mirrors,
  SHA-256 byte equality and canonical inventory completeness".
- `scripts/import_spec.py --check` — "23 spec files match PROVENANCE.json".
- Operation ids bound to `fixture_id=namespace`: 29, unchanged.

### Consequence for assumption A2

A2 said gate 3 substitutes non-reserved properties for `owner=test`. With the recipe
corrected, gate 3 is no longer deviating from the package — it matches it. A2 is
retired rather than left standing as a live assumption.
