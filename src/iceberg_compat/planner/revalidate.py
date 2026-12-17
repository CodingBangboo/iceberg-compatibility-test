"""Revalidation of a registered suite against current evidence (D20).

Generation and registration happen once; execution admission is re-decided whenever
capability evidence changes (after `capability-record`). Revalidation regenerates the
suite under the same generator settings and compares it with the registered manifest,
keyed by ``candidate_id``:

* the candidate set must be identical. A different set means the suite itself drifted
  (code, spec or bounds changed), which is a regeneration, not a revalidation; the
  diff is refused and reported;
* for each candidate, the old and new status and case ID are compared. A plan pending
  atomic evidence whose operations now have measured SUPPORTED records becomes
  ADMITTED and receives a case ID; a plan whose evidence now records a limitation moves
  to the corresponding block. Candidate IDs never change.
"""

from __future__ import annotations

from collections import Counter
from typing import Iterable

ADMITTED_PREFIX = "ADMITTED"


def _admitted(status: str | None) -> bool:
    return bool(status) and str(status).startswith(ADMITTED_PREFIX)


def diff(registered: Iterable[dict], regenerated: Iterable[dict]) -> dict:
    """Compare two record streams by candidate_id (both small enough to index)."""
    old = {r["candidate_id"]: (r.get("status"), r.get("case_id")) for r in registered}
    new = {r["candidate_id"]: (r.get("status"), r.get("case_id")) for r in regenerated}
    missing = sorted(set(old) - set(new))
    added = sorted(set(new) - set(old))
    transitions: Counter = Counter()
    newly_admitted, newly_blocked, case_ids_minted = [], [], 0
    for cid in sorted(set(old) & set(new)):
        (s0, c0), (s1, c1) = old[cid], new[cid]
        if s0 != s1:
            transitions[(s0, s1)] += 1
        if not _admitted(s0) and _admitted(s1):
            newly_admitted.append(cid)
        if _admitted(s0) and not _admitted(s1):
            newly_blocked.append(cid)
        if c0 is None and c1 is not None:
            case_ids_minted += 1
    return {
        "registered": len(old),
        "regenerated": len(new),
        "same_candidate_set": not missing and not added,
        "missing_from_regenerated": missing[:50],
        "missing_count": len(missing),
        "new_in_regenerated": added[:50],
        "new_count": len(added),
        "status_transitions": {f"{a} -> {b}": n for (a, b), n in sorted(transitions.items(),
                                                                       key=lambda kv: str(kv[0]))},
        "newly_admitted": len(newly_admitted),
        "newly_admitted_sample": newly_admitted[:20],
        "newly_blocked": len(newly_blocked),
        "newly_blocked_sample": newly_blocked[:20],
        "case_ids_minted": case_ids_minted,
    }
