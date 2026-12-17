# Generated tests by scenario and category (Phase 4 Steps 5–7)

Source: the final manifests of the merged suites (spec `phase4-r18`).

Every total is split three ways:

- **Ready**: admitted now, with a case ID.
- **Pending**: generated and fully specified, waiting only for measured atomic evidence.
- **Blocked**: some other reason (an unknown capability, an unregistered rejection, a fixture, or a V4/main cell without standing).

## Atomic (Step 5): 34,575 obligations

One operation at fixed releases. Atomic tests never wait for evidence: they *are* the probes that produce it.

| Client/server relation | Total | Ready | Blocked | N/A |
|---|---|---|---|---|
| Old client + new server | 8,298 | 6,894 | 894 | 510 |
| New client + old server | 8,298 | 6,918 | 882 | 498 |
| Same release (baseline) | 5,532 | 4,603 | 593 | 336 |
| With frozen main (experimental) | 12,447 | 10,349 | 1,327 | 771 |

| Area | Total | Ready | Blocked | N/A |
|---|---|---|---|---|
| Data writes and deletes | 7,100 | 5,075 | 1,700 | 325 |
| Partition | 4,700 | 4,700 | 0 | 0 |
| Schema | 4,000 | 3,775 | 225 | 0 |
| Maintenance | 3,000 | 2,875 | 0 | 125 |
| Reads | 3,000 | 2,200 | 700 | 100 |
| Snapshots / refs | 3,000 | 3,000 | 0 | 0 |
| Table | 2,500 | 1,900 | 600 | 0 |
| Format | 1,875 | 500 | 350 | 1,025 |
| Metadata tables | 1,600 | 1,450 | 0 | 150 |
| Streaming | 1,200 | 1,110 | 0 | 90 |
| Migration | 1,000 | 799 | 1 | 200 |
| Catalog | 850 | 630 | 120 | 100 |
| Views | 400 | 400 | 0 | 0 |
| Namespaces | 350 | 350 | 0 | 0 |

By kind: about 30,650 support tests, 3,575 expected safe rejections and 347 capability probes.

## Stateful (Step 6): 7,250 tests

An ordered history on one table at fixed releases.

| Shape | Total | Ready | Pending | Blocked |
|---|---|---|---|---|
| **Multi-step history** | 5,575 | 14 | 4,405 | 1,156 |
| Single operation (curated) | 1,675 | 992 | 0 | 683 |

| Workload pattern | Total | Ready | Pending | Blocked |
|---|---|---|---|---|
| Maintenance | 1,400 | 0 | 974 | 426 |
| Mixed (2+ patterns) | 425 | 0 | 300 | 125 |
| Format evolution | 325 | 5 | 270 | 50 |
| Partition evolution | 300 | 0 | 225 | 75 |
| Data evolution | 250 | 0 | 175 | 75 |
| **Schema evolution** | 250 | 0 | 175 | 75 |
| Historical state (time travel, refs) | 100 | 0 | 75 | 25 |
| No pattern (curated) | 5,325 | 1,001 | 3,011 | 1,313 |

By relation: old client + new server 1,740; new client + old server 1,740; same release 1,160; with main 2,610.

## Dynamic (Step 7): 1,098,920 tests

Client or server binaries are replaced while the table persists.

| Scenario (deck types) | Total | Ready | Pending | Blocked |
|---|---|---|---|---|
| Mixed client + server transitions | 341,120 | 6,220 | 278,900 | 56,000 |
| Server upgrade + rollback (round trips) | 171,200 | 1,790 | 139,090 | 30,320 |
| **Server-only upgrade** (mission 2) | 140,500 | 816 | 109,888 | 29,796 |
| Server rollback | 140,500 | 764 | 110,044 | 29,692 |
| Client upgrade + rollback | 85,600 | 903 | 69,537 | 15,160 |
| Client-only upgrade | 70,250 | 403 | 54,989 | 14,858 |
| Client-only rollback | 70,250 | 393 | 55,011 | 14,846 |
| Restart controls (client / server, each) | 30,600 | 234 | 23,765 | 6,601 |
| Multiple live Spark clients on one table | 18,300 | 781 | 15,259 | 2,260 |

### Where the transition sits

A test appears once per direction and position kind, so a test with two transitions can appear in two rows. Numbers in brackets are ready now.

| Position | Server upgrade | Server rollback | Client upgrade | Client rollback |
|---|---|---|---|---|
| Right after the starting table / fixture | 140,704 | 140,704 | 100,404 | 100,404 |
| Between different kinds of operation | 288,484 | 288,484 | 193,974 | 193,974 |
| **Mid-schema evolution** | **48,460** (0) | 48,460 (0) | 33,670 (0) | 33,670 (0) |
| Mid-data evolution | 19,300 (8) | 19,300 (8) | 11,250 (4) | 11,250 (5) |
| Mid-format evolution | 18,936 (48) | 18,936 (48) | 13,236 (30) | 13,236 (24) |
| Mid-partition evolution | 16,436 (32) | 16,436 (32) | 11,386 (16) | 11,386 (16) |
| Mid-maintenance | 1,600 (0) | 1,600 (0) | 800 (0) | 800 (0) |

### By workload pattern

A test with a mixed-pattern workload counts in more than one row.

| Pattern | Total | Ready |
|---|---|---|
| Maintenance | 476,090 | 0 |
| Partition evolution | 214,690 | 0 |
| **Schema evolution** | 210,840 | 0 |
| Data evolution | 210,490 | 0 |
| Historical state | 179,850 | 0 |
| Format evolution | 142,180 | 319 |
| No pattern (curated) | 464,550 | 12,219 |

### By ordering of transitions

| Ordering | Total |
|---|---|
| Single | 367,200 |
| Mixed, client first | 145,600 |
| Mixed, server first | 145,600 |
| Loop (upgrade then roll back) | 109,200 |
| Partial reverse | 108,600 |
| Repeated (same direction twice) | 54,300 |
| Closed 4-transition walks (8 component signatures) | 88,920 |

### Other splits

- **Session lane:** fresh 854,520; retained client 226,100; multi-actor 18,300.
- **Lane:** adopted 360,960; main 615,416; V4 122,544.
- **Initial format:** V1 260,650; V2 280,540; V3 279,640; V4 278,090.
- **Rollback after a format change:** 76,772 (178 ready).

## What the numbers say

- **Every scenario type and pattern exists in the generated suites.** That includes a server upgrade in the middle of a schema evolution: 48,460 server upgrades and 48,460 server rollbacks placed between two schema changes.
- **Most of them are pending**, because measured evidence so far covers almost only server-1.12.0 cells. Running the linked atomic probes is Phase 4.5/5 scheduling, and it admits these tests without changing their IDs.
- **Two pockets are mostly *blocked* rather than pending:** the V4 lane (90,404 of 122,544 blocked) and the multi-step Stateful histories at main pairs. They need V4/main standing, which is Step 8's work.
