"""WG-01 .. WG-15 acceptance tests for the workload generation addendum.

WG-12 and WG-13 need containers and live in tests/acceptance; everything here is a
pure planner test, which is the point: the addendum is explicit that a pure planner
test cannot close an executor gate, and equally that a handwritten SQL demo cannot
close the generation requirement.
"""

from __future__ import annotations

import json
import random

import pytest

from iceberg_compat.planner import plan as planner
from iceberg_compat.planner.admission import (
    BLOCKED_CAPABILITY_UNKNOWN,
    EXPECTED_NEGATIVE,
    NOT_RUN_BLOCKED_PREFIX,
    validate_stepwise,
)
from iceberg_compat.planner.ledger import candidate_identity
from iceberg_compat.planner.operations import (
    PHASE3_ADAPTERS,
    Applicability,
    Capability,
    CapabilityDecision,
    CapabilityEvidence,
    Registry,
    bind,
)
from iceberg_compat.planner.releases import (
    ALL_DIRECTIONS,
    CLIENT_UPGRADE,
    SERVER_ROLLBACK,
    SERVER_UPGRADE,
    Node,
    bounded_walks,
    compile_schedule,
    configuration_grid,
    direction_counts,
    directed_edges,
    placement_vectors,
    restart_control,
)
from iceberg_compat.planner.workloads import (
    Policy,
    Workload,
    explore,
    initial_state,
    load_curated,
    union,
)

SMALL = Policy(max_semantic_operations=3, max_binary_transitions=2, min_emit_depth=2)


@pytest.fixture(scope="module")
def inventory(repo_root):
    return [o["operation_id"] for o in json.loads(
        (repo_root / "spec" / "phase1" / "operations.json").read_text()
    )]


@pytest.fixture(scope="module")
def interactions(repo_root):
    return json.loads((repo_root / "spec" / "phase2" / "interactions.json").read_text())


@pytest.fixture
def registry(inventory):
    return Registry(inventory)


#: The 14 Phase 3 adapters. The bounded-search tests below check search PROPERTIES
#: (depth bound, prefixes, sibling isolation, order independence, rejected expansions
#: recorded); those hold for any adapter set, and over the full Phase 4 registry each
#: search took 15-35 s. The full registry is still searched by
#: tests/unit/test_search_bound.py (depth 1) and by the Step 5-6 benchmark.
SEARCH_ADAPTERS = frozenset({
    "DELETE.row_cow", "DELETE.row_mor", "FORMAT.upgrade_2_3", "MAINT.rewrite_binpack",
    "MERGE.duplicate_source", "NS.create", "PART.add_identity", "READ.scan",
    "READ.snapshot_id_sql", "REF.tag_create", "SCHEMA.rename_top", "TABLE.create_empty",
    "WRITE.conditional_overwrite", "WRITE.insert_values",
})


def _search_adapters():
    return [a for a in PHASE3_ADAPTERS if a.operation_id in SEARCH_ADAPTERS]


@pytest.fixture
def search_registry(inventory):
    return Registry(inventory, _search_adapters())


@pytest.fixture
def evidence():
    return CapabilityEvidence()


# ---------------------------------------------------------------------------
# WG-01
# ---------------------------------------------------------------------------

class TestWG01InventoryAndReadiness:
    def test_every_inventory_operation_is_visible(self, registry, inventory):
        readiness = registry.readiness()
        assert len(readiness) == len(inventory) == 342
        assert set(readiness) == set(inventory)

    def test_adapter_readiness_is_explicit(self, registry):
        readiness = registry.readiness()
        assert set(readiness.values()) <= {"READY", "NO_ADAPTER"}
        assert readiness["WRITE.insert_values"] == "READY"
        # An operation without an adapter stays visible as NO_ADAPTER, not as
        # unsupported. (STREAM.read_start was the example until Phase 4 Batch E gave it
        # an adapter; MIG.migrate has none, by an evidence-backed disposition.)
        assert readiness["MIG.migrate"] == "NO_ADAPTER"

    def test_no_adapter_is_not_a_runtime_verdict(self, registry, evidence, inventory):
        """A missing adapter must never look like a compatibility result."""
        missing = next(op for op, r in registry.readiness().items() if r == "NO_ADAPTER")
        schedule = compile_schedule((bind(missing),), (), ())
        result = validate_stepwise(
            schedule, initial_state(2, seeded=True), registry, evidence,
            client="1.10.1", server="1.10.1",
        )
        assert result.admitted is False
        assert result.steps[0].status == "NO_ADAPTER"
        assert "Phase 4 gap" in result.steps[0].reason

    def test_adapters_reference_real_inventory_ids(self, registry):
        """Guards against drift between our adapters and the spec inventory."""
        assert registry.unknown_to_inventory() == []


# ---------------------------------------------------------------------------
# WG-02
# ---------------------------------------------------------------------------

class TestWG02ConfigurationGridAndEdges:
    CLIENTS = ("1.10.1", "1.12.0")
    SERVERS = ("1.10.1", "1.12.0")
    FORMATS = (1, 2, 3, 4)

    def test_sixteen_configuration_format_obligations(self):
        grid = configuration_grid(self.CLIENTS, self.SERVERS, self.FORMATS)
        assert len(grid) == 16
        assert len(set(grid)) == 16

    def test_diagonals_are_present(self):
        grid = configuration_grid(self.CLIENTS, self.SERVERS, self.FORMATS)
        for release in self.CLIENTS:
            assert any(c == release and s == release for c, s, _ in grid)

    def test_every_format_binds_to_every_pair(self):
        grid = configuration_grid(self.CLIENTS, self.SERVERS, self.FORMATS)
        for client in self.CLIENTS:
            for server in self.SERVERS:
                formats = {f for c, s, f in grid if c == client and s == server}
                assert formats == set(self.FORMATS)

    def test_eight_directed_edges_two_per_direction(self):
        edges = directed_edges(self.CLIENTS, self.SERVERS)
        assert len(edges) == 8
        counts = direction_counts(edges)
        assert counts == {d: 2 for d in ALL_DIRECTIONS}

    def test_thirty_two_edge_format_obligations(self):
        edges = directed_edges(self.CLIENTS, self.SERVERS)
        assert len(edges) * len(self.FORMATS) == 32

    def test_full_census_matches_the_contract(self, repo_root):
        """Four stable releases: 64 configuration cells, 96 edges, 24 per direction."""
        contract = json.loads(
            (repo_root / "spec" / "phase2" / "workload_transition_contract.json").read_text()
        )["raw_stable_counts"]
        clients = servers = ("1.10.1", "1.10.2", "1.11.0", "1.12.0")
        grid = configuration_grid(clients, servers, self.FORMATS)
        edges = directed_edges(clients, servers)
        assert len(grid) == contract["configuration_format"] == 64
        assert len(edges) == contract["directed_binary_edges"] == 96
        assert direction_counts(edges) == {d: contract["edges_per_direction"] for d in ALL_DIRECTIONS}
        assert len(edges) * len(self.FORMATS) == contract["binary_edge_format"] == 384

    def test_skipped_edges_are_enumerated(self):
        """Not just adjacent releases: 1.10.1 -> 1.12.0 must exist too."""
        releases = ("1.10.1", "1.10.2", "1.11.0", "1.12.0")
        edges = directed_edges(("1.10.1",), releases)
        skipped = [e for e in edges if not e.adjacent]
        assert skipped, "skip edges must be generated"
        assert any(e.from_pin == "1.10.1" and e.to_pin == "1.12.0" for e in edges)


# ---------------------------------------------------------------------------
# WG-03
# ---------------------------------------------------------------------------

class TestWG03BoundedSearch:
    def test_search_from_empty_root_produces_histories(self, search_registry, evidence):
        workloads, ledger = explore(
            initial_state(2, seeded=False), search_registry, SMALL, evidence, table_format=2
        )
        assert len(workloads) >= 2
        assert len({w.semantic_identity for w in workloads}) == len(workloads)

    def test_search_from_seeded_root_produces_histories(self, search_registry, evidence):
        workloads, _ = explore(
            initial_state(2, seeded=True), search_registry, SMALL, evidence,
            table_format=2, root_fixture="base",
        )
        assert len(workloads) >= 2
        assert all(w.root_fixture == "base" for w in workloads)

    def test_insert_before_create_is_rejected_in_the_positive_lane(self, registry, evidence):
        """The classic structural check: INSERT needs a table."""
        from iceberg_compat.planner.operations import InsertValues

        empty = initial_state(2, seeded=False)
        decision = InsertValues().structural_precondition(empty, {"start_id": 1})
        assert decision.applicability is Applicability.NOT_APPLICABLE
        assert "table does not exist" in decision.reason

    def test_rejected_expansions_are_recorded_not_silently_skipped(self, search_registry, evidence):
        _, ledger = explore(
            initial_state(2, seeded=False), search_registry, SMALL, evidence, table_format=2
        )
        counts = ledger.counts()
        assert counts["expansions_evaluated"] > 0
        assert counts["structurally_rejected"] > 0
        assert counts["frontier_nodes"] > 0
        assert any("table does not exist" in r["reason"] for r in ledger.rejected)

    def test_useful_prefixes_are_emitted_not_only_leaves(self, search_registry, evidence):
        """A prefix is itself a complete workload."""
        workloads, _ = explore(
            initial_state(2, seeded=True), search_registry, SMALL, evidence,
            table_format=2, root_fixture="base",
        )
        lengths = {len(w) for w in workloads}
        assert min(lengths) < SMALL.max_semantic_operations

    def test_depth_bound_is_respected(self, search_registry, evidence):
        workloads, _ = explore(
            initial_state(2, seeded=True), search_registry, SMALL, evidence,
            table_format=2, root_fixture="base",
        )
        assert max(len(w) for w in workloads) <= SMALL.max_semantic_operations

    def test_unknown_effects_never_invent_a_successor(self, search_registry, evidence):
        """An adapter with an unknown effect model must not advance the search."""
        _, ledger = explore(
            initial_state(2, seeded=True), search_registry, SMALL, evidence,
            table_format=2, root_fixture="base",
        )
        # Unresolved entries carry a reason rather than a fabricated child state.
        for entry in ledger.unresolved:
            assert entry["reason"]


# ---------------------------------------------------------------------------
# WG-04
# ---------------------------------------------------------------------------

class TestWG04SiblingIsolation:
    def test_state_is_immutable_so_siblings_cannot_interfere(self, registry, evidence):
        from iceberg_compat.planner.operations import DeleteRowsCow, InsertValues

        parent = initial_state(2, seeded=True)
        parent_rows = parent.table.rows.as_dicts()

        branch_a = InsertValues().expected_effect(parent, {"start_id": 5}, "success").state
        branch_b = DeleteRowsCow().expected_effect(
            parent, {"column": "p", "value": "b"}, "success"
        ).state

        # The parent is untouched by either branch.
        assert parent.table.rows.as_dicts() == parent_rows
        assert branch_a is not None and branch_b is not None
        assert branch_a.table.rows.as_dicts() != branch_b.table.rows.as_dicts()

    def test_typed_state_after_each_step_is_predicted(self, registry, evidence):
        from iceberg_compat.planner.operations import InsertValues, RenameColumn

        state = initial_state(2, seeded=True)
        # The base fixture: four rows across two commits, spanning two partition values.
        assert len(state.table.rows) == 4
        assert len(state.table.snapshot_history) == 2
        state = InsertValues().expected_effect(state, {"start_id": 5}, "success").state
        assert len(state.table.rows) == 5
        before = state.table.schema.by_name("v")
        state = RenameColumn().expected_effect(state, {"from": "v", "to": "value"}, "success").state
        after = state.table.schema.by_name("value")
        # The field id survives the rename; that is the property worth asserting.
        assert before is not None and after is not None
        assert before.field_id == after.field_id
        assert all("value" in row for row in state.table.rows.as_dicts())


# ---------------------------------------------------------------------------
# WG-05
# ---------------------------------------------------------------------------

class TestWG05CuratedLoadingAndUnion:
    def test_curated_records_compile_into_workloads(self, registry, interactions):
        workloads, rejections = load_curated(interactions, registry, SMALL, table_format=2)
        assert workloads, "at least some curated interactions must compile"
        assert all("curated" in w.provenance for w in workloads)
        assert all(w.origin_ids for w in workloads)

    def test_uncompilable_curated_records_are_retained_with_reasons(
        self, registry, interactions
    ):
        _, rejections = load_curated(interactions, registry, SMALL, table_format=2)
        assert rejections
        for rejection in rejections:
            assert rejection["reason"]
            assert rejection["interaction_id"]
        # The dominant reason must be a declared Phase 4 gap, not "unsupported".
        assert any("adapter not implemented" in r["reason"] for r in rejections)

    def test_curated_and_search_share_one_representation(self, search_registry, evidence, interactions):
        curated, _ = load_curated(interactions, search_registry, SMALL, table_format=2)
        generated, _ = explore(
            initial_state(2, seeded=True), search_registry, SMALL, evidence,
            table_format=2, root_fixture="base",
        )
        assert all(isinstance(w, Workload) for w in curated + generated)

    def test_exact_duplicates_retain_both_origins(self):
        """When lanes coincide, provenance is merged, never discarded."""
        actions = (bind("WRITE.insert_values", {"start_id": 2}),)
        a = Workload(actions, 2, root_fixture="base", provenance=("search",))
        b = Workload(actions, 2, root_fixture="base", provenance=("curated",),
                     origin_ids=("INT.example",))
        merged = union([a], [b])
        assert len(merged) == 1
        assert set(merged[0].provenance) == {"search", "curated"}
        assert merged[0].origin_ids == ("INT.example",)

    def test_union_does_not_merge_different_roots(self):
        actions = (bind("WRITE.insert_values", {"start_id": 2}),)
        merged = union(
            [Workload(actions, 2, root_fixture="base")],
            [Workload(actions, 2, root_fixture="empty")],
        )
        assert len(merged) == 2


# ---------------------------------------------------------------------------
# WG-06
# ---------------------------------------------------------------------------

class TestWG06HistoryDistinction:
    def test_different_order_is_a_different_workload(self):
        insert = bind("WRITE.insert_values", {"start_id": 2})
        rename = bind("SCHEMA.rename_top", {"from": "v", "to": "value"})
        first = Workload((insert, rename), 2, root_fixture="base")
        second = Workload((rename, insert), 2, root_fixture="base")
        assert first.semantic_identity != second.semantic_identity
        assert len(union([first], [second])) == 2

    def test_same_rows_different_history_stay_distinct(self, registry, evidence):
        """Endpoint state must never collapse histories."""
        from iceberg_compat.planner.operations import DeleteRowsCow, InsertValues

        state = initial_state(2, seeded=True)
        # Two routes that both end with the seeded row removed and one added.
        route_a = InsertValues().expected_effect(state, {"start_id": 9}, "success").state
        route_a = DeleteRowsCow().expected_effect(
            route_a, {"column": "p", "value": "b"}, "success"
        ).state
        route_b = DeleteRowsCow().expected_effect(
            state, {"column": "p", "value": "b"}, "success"
        ).state
        route_b = InsertValues().expected_effect(route_b, {"start_id": 9}, "success").state
        # Even if rows coincide, the snapshot histories differ and are retained.
        assert route_a is not None and route_b is not None
        assert [s.kind for s in route_a.table.snapshot_history] != [
            s.kind for s in route_b.table.snapshot_history
        ]

    def test_placement_changes_the_candidate_identity(self):
        common = dict(
            mode="dynamic", client="1.10.1", server="1.10.1", initial_format=2,
            workload_identity="WL.x", path=("server_upgrade[1.10.1^1.12.0]",),
            session_mode="fresh", policy_version="v1",
        )
        assert candidate_identity(**common, placements=(1,)) != candidate_identity(
            **common, placements=(2,)
        )


# ---------------------------------------------------------------------------
# WG-07
# ---------------------------------------------------------------------------

class TestWG07ConstraintDecisions:
    def test_each_decision_class_is_separately_observable(self, registry):
        evidence = CapabilityEvidence()
        state = initial_state(2, seeded=True)

        # UNKNOWN by default -- no evidence recorded.
        from iceberg_compat.planner.operations import (
            DeleteRowsMor,
            InsertValues,
            MergeDuplicateSource,
        )

        from ._emulated_overwrite import ConditionalOverwrite  # test-only since D16

        assert ConditionalOverwrite().capability(state, {}, evidence).capability is Capability.UNKNOWN
        assert InsertValues().capability(state, {}, evidence).capability is Capability.SUPPORTED

        # KNOWN_UNSUPPORTED via the format floor: MoR delete needs V2+.
        v1 = initial_state(1, seeded=True)
        decision = DeleteRowsMor().capability(v1, {}, evidence)
        assert decision.capability is Capability.KNOWN_UNSUPPORTED
        assert "format" in decision.reason

        # EXPECTED_NEGATIVE is structural, not a capability verdict.
        negative = MergeDuplicateSource().structural_precondition(state, {})
        assert negative.applicability is Applicability.EXPECTED_NEGATIVE

    def test_unknown_is_never_promoted_to_expected_rejection(self, registry):
        evidence = CapabilityEvidence()
        schedule = compile_schedule((bind("WRITE.conditional_overwrite"),), (), ())
        result = validate_stepwise(
            schedule, initial_state(2, seeded=True), registry, evidence,
            client="1.10.1", server="1.10.1",
        )
        assert result.steps[0].status == BLOCKED_CAPABILITY_UNKNOWN
        assert result.steps[0].status != EXPECTED_NEGATIVE
        assert result.admitted is False

    def test_known_unsupported_becomes_a_safe_negative_obligation(self, registry):
        """Evidence-backed unsupported is testable; unknown is not."""
        evidence = CapabilityEvidence()
        schedule = compile_schedule(
            (bind("DELETE.row_mor", {"column": "p", "value": "b"}),), (), ()
        )
        result = validate_stepwise(
            schedule, initial_state(1, seeded=True), registry, evidence,
            client="1.10.1", server="1.10.1",
        )
        assert result.steps[0].status == EXPECTED_NEGATIVE
        assert "known unsupported" in result.steps[0].reason

    def test_expected_rejection_leaves_state_unchanged(self, registry):
        from iceberg_compat.planner.operations import MergeDuplicateSource

        state = initial_state(2, seeded=True)
        effect = MergeDuplicateSource().expected_effect(state, {}, "expected_rejection")
        assert effect.outcome == "expected_rejection"
        assert effect.state is not None
        assert effect.state.table.rows.as_dicts() == state.table.rows.as_dicts()
        assert len(effect.state.table.snapshot_history) == len(state.table.snapshot_history)

    def test_oracle_for_rejection_forbids_a_new_commit(self, registry):
        from iceberg_compat.planner.operations import MergeDuplicateSource

        state = initial_state(2, seeded=True)
        oracle = MergeDuplicateSource().independent_oracle(state, state, "expected_rejection")
        assert oracle["forbidden"] == "any new committed snapshot"
        assert oracle["rows_must_equal"] == state.table.rows.as_dicts()


# ---------------------------------------------------------------------------
# WG-08
# ---------------------------------------------------------------------------

class TestWG08BoundaryInterleaving:
    def test_four_operations_give_three_one_edge_placements(self):
        assert placement_vectors(4, 1) == [(1,), (2,), (3,)]

    def test_two_ordered_edges_give_three_distinct_boundary_placements(self):
        assert placement_vectors(4, 2) == [(1, 2), (1, 3), (2, 3)]

    def test_same_boundary_control_is_opt_in_and_separate(self):
        default = placement_vectors(4, 2)
        control = placement_vectors(4, 2, allow_same_boundary=True)
        assert (1, 1) not in default
        assert (1, 1) in control
        assert len(control) > len(default)

    def test_compile_schedule_preserves_both_orders(self):
        actions = tuple(bind(f"OP{i}") for i in range(1, 5))
        edges = directed_edges(("1.10.1",), ("1.10.1", "1.12.0"))
        path = (
            next(e for e in edges if e.direction == SERVER_UPGRADE),
            next(e for e in edges if e.direction == SERVER_ROLLBACK),
        )
        schedule = compile_schedule(actions, path, (1, 3))
        kinds = [kind for kind, _ in schedule]
        assert kinds == [
            "operation", "transition", "operation", "operation", "transition", "operation"
        ]
        # Transition order within the path is preserved.
        transitions = [item for kind, item in schedule if kind == "transition"]
        assert [t.direction for t in transitions] == [SERVER_UPGRADE, SERVER_ROLLBACK]

    def test_placement_count_mismatch_is_rejected(self):
        with pytest.raises(ValueError, match="placements"):
            compile_schedule((bind("A"), bind("B")), (), (1,))

    def test_no_placement_outside_internal_boundaries(self):
        for vector in placement_vectors(4, 2):
            assert all(1 <= boundary <= 3 for boundary in vector)


# ---------------------------------------------------------------------------
# WG-09
# ---------------------------------------------------------------------------

class TestWG09DirectionOrderAndLoops:
    CLIENTS = ("1.10.1", "1.12.0")
    SERVERS = ("1.10.1", "1.12.0")

    def test_all_four_directions_are_emitted(self):
        edges = directed_edges(self.CLIENTS, self.SERVERS)
        assert set(direction_counts(edges)) == set(ALL_DIRECTIONS)
        assert all(count > 0 for count in direction_counts(edges).values())

    def test_round_trip_paths_survive(self):
        """upgrade-then-rollback returns to its origin and must not be pruned."""
        edges = directed_edges(self.CLIENTS, self.SERVERS)
        start = Node("1.10.1", "1.10.1")
        walks = bounded_walks(start, edges, 2)
        round_trips = [
            w for w in walks
            if len(w) == 2 and w[0].source == start and w[-1].target == start
        ]
        assert round_trips, "a visited-node set would have deleted these"

    def test_both_mixed_orders_are_present(self):
        edges = directed_edges(self.CLIENTS, self.SERVERS)
        walks = bounded_walks(Node("1.10.1", "1.10.1"), edges, 2)
        server_first = [
            w for w in walks
            if len(w) == 2 and w[0].component == "server" and w[1].component == "client"
        ]
        client_first = [
            w for w in walks
            if len(w) == 2 and w[0].component == "client" and w[1].component == "server"
        ]
        assert server_first and client_first

    def test_direct_reverse_edge_exists_independently(self):
        edges = directed_edges(self.CLIENTS, self.SERVERS)
        assert any(
            e.direction == SERVER_ROLLBACK
            and e.source == Node("1.10.1", "1.12.0")
            and e.target == Node("1.10.1", "1.10.1")
            for e in edges
        )

    def test_restart_control_is_not_a_transition(self):
        control = restart_control(Node("1.10.1", "1.10.1"), "server")
        assert control.direction not in ALL_DIRECTIONS
        assert control.source == control.target
        assert direction_counts([control]) == {d: 0 for d in ALL_DIRECTIONS}


# ---------------------------------------------------------------------------
# WG-10
# ---------------------------------------------------------------------------

class TestWG10StepwiseRevalidation:
    def test_capability_loss_after_a_transition_blocks_the_suffix(self, registry):
        """A workload valid under its original pins is revalidated after a change."""
        evidence = CapabilityEvidence(
            {"MAINT.rewrite_binpack": CapabilityDecision(Capability.SUPPORTED, "seeded")}
        )
        actions = (
            bind("WRITE.insert_values", {"start_id": 2}),
            bind("MAINT.rewrite_binpack"),
            bind("READ.scan"),
        )
        edges = directed_edges(("1.10.1",), ("1.10.1", "1.12.0"))
        upgrade = next(e for e in edges if e.direction == SERVER_UPGRADE)
        schedule = compile_schedule(actions, (upgrade,), (1,))

        ok = validate_stepwise(
            schedule, initial_state(2, seeded=True), registry, evidence,
            client="1.10.1", server="1.10.1",
        )
        assert ok.admitted is True

        # Now withdraw the evidence: the affected step blocks and the suffix is not run.
        unknown = CapabilityEvidence()
        blocked = validate_stepwise(
            schedule, initial_state(2, seeded=True), registry, unknown,
            client="1.10.1", server="1.10.1",
        )
        assert blocked.admitted is False
        statuses = [s.status for s in blocked.steps]
        assert BLOCKED_CAPABILITY_UNKNOWN in statuses
        assert NOT_RUN_BLOCKED_PREFIX in statuses

    def test_blocked_prefix_never_yields_an_executed_suffix(self, registry):
        evidence = CapabilityEvidence()
        actions = (bind("WRITE.conditional_overwrite"), bind("READ.scan"))
        result = validate_stepwise(
            compile_schedule(actions, (), ()), initial_state(2, seeded=True),
            registry, evidence, client="1.10.1", server="1.10.1",
        )
        assert result.steps[-1].status == NOT_RUN_BLOCKED_PREFIX

    def test_initial_and_current_format_stay_distinct(self, registry):
        evidence = CapabilityEvidence()
        actions = (
            bind("WRITE.insert_values", {"start_id": 2}),
            bind("FORMAT.upgrade_2_3", {"to": 3}),
            bind("READ.scan"),
        )
        result = validate_stepwise(
            compile_schedule(actions, (), ()), initial_state(2, seeded=True),
            registry, evidence, client="1.10.1", server="1.10.1",
        )
        last = result.steps[-1]
        assert last.initial_format == 2
        assert last.current_format == 3

    def test_verification_point_recorded_after_every_transition(self, registry):
        evidence = CapabilityEvidence()
        edges = directed_edges(("1.10.1",), ("1.10.1", "1.12.0"))
        upgrade = next(e for e in edges if e.direction == SERVER_UPGRADE)
        actions = (bind("WRITE.insert_values", {"start_id": 2}), bind("READ.scan"))
        result = validate_stepwise(
            compile_schedule(actions, (upgrade,), (1,)), initial_state(2, seeded=True),
            registry, evidence, client="1.10.1", server="1.10.1",
        )
        assert result.verification_points
        point = result.verification_points[0]
        assert point["requirement"] == "verify state before next mutation"
        assert "table uuid" in point["checks"]


# ---------------------------------------------------------------------------
# WG-11
# ---------------------------------------------------------------------------

class TestWG11FormatEvolution:
    def test_explicit_upgrade_advances_the_current_format(self):
        from iceberg_compat.planner.operations import UpgradeFormat

        state = initial_state(2, seeded=True)
        effect = UpgradeFormat().expected_effect(state, {"to": 3}, "success")
        assert effect.state is not None
        assert effect.state.table.format_version == 3
        # Logical identity is retained across the upgrade.
        assert effect.state.table.logical_table_id == state.table.logical_table_id
        assert effect.state.initial_format == 2

    def test_binary_rollback_does_not_downgrade_the_format(self, registry):
        """Replacing a binary cannot revert the table format."""
        evidence = CapabilityEvidence()
        edges = directed_edges(("1.10.1",), ("1.10.1", "1.12.0"))
        rollback = next(e for e in edges if e.direction == SERVER_ROLLBACK)
        actions = (bind("FORMAT.upgrade_2_3", {"to": 3}), bind("READ.scan"))
        result = validate_stepwise(
            compile_schedule(actions, (rollback,), (1,)), initial_state(2, seeded=True),
            registry, evidence, client="1.10.1", server="1.12.0",
        )
        transition_step = next(s for s in result.steps if s.kind == "transition")
        assert transition_step.current_format == 3
        assert result.steps[-1].current_format == 3

    def test_format_downgrade_is_not_an_upgrade_route(self):
        from iceberg_compat.planner.operations import UpgradeFormat

        state = initial_state(3, seeded=True)
        decision = UpgradeFormat().structural_precondition(state, {"to": 2})
        assert decision.applicability is Applicability.NOT_APPLICABLE
        assert "negative case" in decision.reason

    def test_v4_upgrade_capability_is_unknown_not_supported(self):
        from iceberg_compat.planner.operations import UpgradeFormat

        state = initial_state(3, seeded=True)
        decision = UpgradeFormat().capability(state, {"to": 4}, CapabilityEvidence())
        assert decision.capability is Capability.UNKNOWN
        assert "draft" in decision.reason

    def test_newer_format_feature_without_upgrade_is_handled_separately(self, registry):
        """MoR delete on V1 is a safe-negative, not an implicit upgrade."""
        evidence = CapabilityEvidence()
        result = validate_stepwise(
            compile_schedule((bind("DELETE.row_mor", {"column": "p", "value": "b"}),), (), ()),
            initial_state(1, seeded=True), registry, evidence,
            client="1.10.1", server="1.10.1",
        )
        assert result.steps[0].status == EXPECTED_NEGATIVE
        assert result.steps[0].current_format == 1

    def test_mor_delete_expects_the_right_artifact_per_format(self):
        from iceberg_compat.planner.operations import DeleteRowsMor

        v2 = DeleteRowsMor().expected_effect(
            initial_state(2, seeded=True), {"column": "p", "value": "b"}, "success"
        ).state
        v3 = DeleteRowsMor().expected_effect(
            initial_state(3, seeded=True), {"column": "p", "value": "b"}, "success"
        ).state
        assert v2 is not None and v3 is not None
        assert v2.table.artifact_expectations[0].kind == "position_delete"
        # V3 prohibits new position deletes; deletion vectors replace them.
        assert v3.table.artifact_expectations[0].kind == "deletion_vector"


# ---------------------------------------------------------------------------
# WG-14
# ---------------------------------------------------------------------------

class TestWG14DeterminismAndIdentity:
    def test_shuffled_adapter_order_yields_identical_output(self, inventory, evidence):
        shuffled = _search_adapters()
        random.Random(7).shuffle(shuffled)
        a, _ = explore(
            initial_state(2, seeded=True), Registry(inventory, _search_adapters()), SMALL, evidence,
            table_format=2, root_fixture="base",
        )
        b, _ = explore(
            initial_state(2, seeded=True), Registry(inventory, shuffled), SMALL, evidence,
            table_format=2, root_fixture="base",
        )
        assert [w.semantic_identity for w in a] == [w.semantic_identity for w in b]

    def test_shuffled_inventory_order_yields_identical_readiness(self, inventory):
        shuffled = list(inventory)
        random.Random(11).shuffle(shuffled)
        assert Registry(inventory).readiness() == Registry(shuffled).readiness()

    def test_identity_is_stable_across_repeated_calls(self):
        kwargs = dict(
            mode="dynamic", client="1.10.1", server="1.12.0", initial_format=2,
            workload_identity="WL.abc", path=("server_upgrade[a^b]",),
            placements=(1,), session_mode="fresh", policy_version="v1",
        )
        assert candidate_identity(**kwargs) == candidate_identity(**kwargs)

    def test_session_mode_changes_the_identity(self):
        kwargs = dict(
            mode="dynamic", client="1.10.1", server="1.12.0", initial_format=2,
            workload_identity="WL.abc", path=("server_upgrade[a^b]",),
            placements=(1,), policy_version="v1",
        )
        assert candidate_identity(**kwargs, session_mode="fresh") != candidate_identity(
            **kwargs, session_mode="retained"
        )

    def test_path_order_changes_the_identity(self):
        kwargs = dict(
            mode="dynamic", client="1.10.1", server="1.12.0", initial_format=2,
            workload_identity="WL.abc", placements=(1, 2), session_mode="fresh",
            policy_version="v1",
        )
        assert candidate_identity(**kwargs, path=("a", "b")) != candidate_identity(
            **kwargs, path=("b", "a")
        )


# ---------------------------------------------------------------------------
# WG-15
# ---------------------------------------------------------------------------

class TestWG15V4AndFutureFormats:
    def test_all_four_formats_register_before_gating(self, repo_root):
        inputs = planner.load_inputs(repo_root)
        assert set(inputs.formats) == {1, 2, 3, 4}
        grid = configuration_grid(inputs.clients, inputs.servers, inputs.formats)
        assert {f for _, _, f in grid} == {1, 2, 3, 4}

    def test_no_hard_coded_format_cap_in_the_planner(self, repo_root):
        """Formats are registry-driven; a synthetic future format must plan."""
        inputs = planner.load_inputs(repo_root)
        synthetic = tuple(inputs.formats) + (99,)
        grid = configuration_grid(inputs.clients, inputs.servers, synthetic)
        assert 99 in {f for _, _, f in grid}

    def test_synthetic_future_format_is_unknown_not_supported(self):
        from iceberg_compat.planner.operations import CreateTable

        decision = CreateTable().capability(
            initial_state(2, seeded=False), {"format_version": 99}, CapabilityEvidence()
        )
        assert decision.capability is Capability.UNKNOWN

    def test_v4_obligations_are_registered_for_every_pair(self, repo_root):
        inputs = planner.load_inputs(repo_root)
        grid = configuration_grid(inputs.clients, inputs.servers, inputs.formats)
        v4_cells = [(c, s) for c, s, f in grid if f == 4]
        assert len(v4_cells) == len(inputs.clients) * len(inputs.servers) == 16

    def test_existing_v4_gate_is_not_weakened(self, repo_root):
        """The separate V4 lane in the lockfile must still refuse to be a pass."""
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        v4 = lockfile["experimental_v4"]
        assert v4["is_pass"] is False
        assert v4["lane"] == "experimental"
        # And the guard must hold against a mutated lockfile, not just this one.
        from iceberg_compat.reports import blockers

        mutated = json.loads(json.dumps(lockfile))
        mutated["experimental_v4"]["is_pass"] = True
        with pytest.raises(AssertionError, match="can never be a pass"):
            blockers.assert_no_blocked_pass(mutated)


class TestFixtureIsNotVacuous:
    """A fixture a single delete empties makes every later row assertion vacuous.

    Caught during WG-12: the suffix of a dynamic plan was asserting 0 rows against
    0 rows and passing trivially.
    """

    def test_base_fixture_spans_two_partition_values(self):
        rows = initial_state(2, seeded=True).table.rows.as_dicts()
        assert len({r["p"] for r in rows}) >= 2

    def test_deleting_one_partition_leaves_rows(self):
        from iceberg_compat.planner.operations import DeleteRowsMor

        state = initial_state(2, seeded=True)
        after = DeleteRowsMor().expected_effect(
            state, {"column": "p", "value": "b"}, "success"
        ).state
        assert after is not None
        assert len(after.table.rows) > 0, "oracle would otherwise be vacuous"
        assert len(after.table.rows) < len(state.table.rows)

    def test_base_fixture_includes_a_null(self):
        """NULL handling is the trap that bit the first attestation run."""
        rows = initial_state(2, seeded=True).table.rows.as_dicts()
        assert any(r["note"] is None for r in rows)
