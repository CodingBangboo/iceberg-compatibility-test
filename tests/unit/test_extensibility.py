"""Synthetic future-format extensibility -- the structural claim only.

Proves that adding a format is data plus adapters, not a core edit. Proves nothing
about Iceberg supporting any format.
"""

from __future__ import annotations

import dataclasses

import pytest

from iceberg_compat.planner.operations import (
    Capability,
    CapabilityDecision,
    CapabilityEvidence,
    CapabilityKey,
    InsertValues,
)
from iceberg_compat.planner.workloads import initial_state
from iceberg_compat.runner import extensibility


@pytest.fixture(scope="module")
def evidence_report(repo_root):
    return extensibility.run(repo_root)


class TestCapabilityKeying:
    """handover section 3: the capability key includes format, not just operation."""

    def test_format_scoped_entry_beats_a_generic_one(self):
        evidence = CapabilityEvidence({
            "WRITE.insert_values": CapabilityDecision(Capability.UNKNOWN, "generic"),
            CapabilityKey("WRITE.insert_values", table_format=99):
                CapabilityDecision(Capability.SUPPORTED, "mock"),
        })
        at_v2 = initial_state(2, seeded=True)
        at_v99 = dataclasses.replace(
            at_v2, table=dataclasses.replace(at_v2.table, format_version=99)
        )
        assert evidence.lookup("WRITE.insert_values", at_v2).capability is Capability.UNKNOWN
        assert evidence.lookup("WRITE.insert_values", at_v99).capability is Capability.SUPPORTED

    def test_client_and_server_can_be_pinned(self):
        evidence = CapabilityEvidence({
            CapabilityKey("READ.scan", client="1.10.1", server="1.12.0"):
                CapabilityDecision(Capability.KNOWN_UNSUPPORTED, "pinned pair"),
        })
        state = dataclasses.replace(
            initial_state(2, seeded=True), client_pin="1.10.1", server_pin="1.12.0"
        )
        assert evidence.lookup("READ.scan", state).capability is Capability.KNOWN_UNSUPPORTED
        other = dataclasses.replace(state, server_pin="1.10.1")
        assert evidence.lookup("READ.scan", other).capability is Capability.UNKNOWN

    def test_unknown_is_still_the_default(self):
        state = initial_state(2, seeded=True)
        assert CapabilityEvidence().lookup("ANY.op", state).capability is Capability.UNKNOWN


class TestAdaptersCannotVouchForUnseenFormats:
    """The flaw the synthetic test caught: unconditional SUPPORTED claims."""

    def test_adapter_defers_outside_its_evidenced_formats(self):
        state = initial_state(2, seeded=True)
        at_v99 = dataclasses.replace(
            state, table=dataclasses.replace(state.table, format_version=99)
        )
        decision = InsertValues().capability(at_v99, {}, CapabilityEvidence())
        assert decision.capability is Capability.UNKNOWN, (
            "an adapter must not claim support for a format it has no evidence for"
        )

    def test_adapter_still_claims_inside_its_evidenced_formats(self):
        state = initial_state(2, seeded=True)
        decision = InsertValues().capability(state, {}, CapabilityEvidence())
        assert decision.capability is Capability.SUPPORTED

    def test_mock_capability_can_unblock_a_synthetic_format(self):
        state = initial_state(2, seeded=True)
        at_v99 = dataclasses.replace(
            state, table=dataclasses.replace(state.table, format_version=99)
        )
        evidence = CapabilityEvidence({
            CapabilityKey("WRITE.insert_values", table_format=99):
                CapabilityDecision(Capability.SUPPORTED, "mock"),
        })
        assert InsertValues().capability(at_v99, {}, evidence).capability is Capability.SUPPORTED


@pytest.mark.slow  # every test here uses evidence_report: 3 generate() calls
class TestExtensibilityContract:
    def test_all_checks_pass(self, evidence_report):
        assert evidence_report["passed"] is True

    def test_unknown_capability_stays_blocked(self, evidence_report):
        check = evidence_report["unknown_capability_stays_blocked"]
        assert check["passed"] and check["obligations_bound"] > 0
        assert check["wrongly_admitted"] == 0

    def test_adopted_denominators_are_untouched(self, evidence_report):
        by_format = evidence_report["adopted_denominators_unchanged"]["by_format"]
        for fmt in ("1", "2", "3", "4"):
            assert by_format[fmt]["baseline"] == by_format[fmt]["with_synthetic"]

    def test_synthetic_gets_its_own_lane(self, evidence_report):
        lanes = evidence_report["reported_in_experimental_lane"]["lanes"]
        assert lanes["experimental_synthetic"] > 0
        assert lanes["adopted"] > 0
        assert lanes["experimental_v4"] > 0

    def test_core_modules_do_not_reference_the_synthetic_format(self, evidence_report):
        assert evidence_report["core_unmodified"]["passed"] is True

    def test_scope_limit_is_stated(self, evidence_report):
        assert "NOT evidence that Iceberg supports" in evidence_report["scope_limit"]
        assert "does not substitute for the real V4 lane" in evidence_report["scope_limit"]
