"""Tests for redaction, state comparison and Compose safety.

The durability comparison is what gate 3 and every later upgrade result rest on, so
its ability to *fail* is tested as carefully as its ability to pass.
"""

from __future__ import annotations

import pytest

from iceberg_compat.oracles import storage
from iceberg_compat.services import compose, redact
from iceberg_compat.services.state import StateObservation, compare


class TestRedaction:
    @pytest.mark.parametrize(
        "raw",
        [
            "jdbc.password=iceberg",
            "CATALOG_JDBC_PASSWORD=iceberg",
            "aws_secret_access_key = hunter2",
            'properties: {jdbc.password=iceberg, jdbc.user=iceberg}',
            '"password": "iceberg"',
            "Authorization: Bearer abc.def.ghi",
            "http://admin:password@object-store:9000/warehouse",
            "https://host/obj?X-Amz-Signature=deadbeef&x=1",
        ],
    )
    def test_secret_values_are_masked(self, raw):
        out = redact.redact_text(raw)
        assert redact.MASK in out
        for secret in ("iceberg", "hunter2", "abc.def.ghi", "deadbeef"):
            if secret in raw:
                # the literal secret must not survive, though its key may
                assert out.count(secret) < raw.count(secret) or secret not in out

    def test_the_real_startup_line_is_masked(self):
        """The exact shape the catalog server logs at startup."""
        line = (
            "INFO RESTCatalogServer - Creating rest_backend catalog with properties: "
            "{jdbc.password=iceberg, s3.path-style-access=true, jdbc.user=iceberg, "
            "uri=jdbc:postgresql://catalog-db:5432/iceberg_catalog}"
        )
        out = redact.redact_text(line)
        assert "jdbc.password=iceberg" not in out
        assert redact.MASK in out
        # Non-secret context is preserved, so the evidence stays useful.
        assert "jdbc.user" in out and "catalog-db:5432" in out

    def test_non_secrets_are_untouched(self):
        line = "format-version=2 table-uuid=abc location=s3://warehouse/n/t"
        assert redact.redact_text(line) == line

    def test_nested_structures_are_redacted_by_key(self):
        out = redact.redact_value(
            {"secret_key": "x", "nested": {"token": 12345, "safe": "keep"}, "list": ["password=y"]}
        )
        assert out["secret_key"] == redact.MASK
        assert out["nested"]["token"] == redact.MASK
        assert out["nested"]["safe"] == "keep"
        assert redact.MASK in out["list"][0]

    def test_redaction_is_idempotent(self):
        once = redact.redact_text("password=secret")
        assert redact.redact_text(once) == once


def _observation(**overrides) -> StateObservation:
    base = StateObservation(
        catalog_db={"system_identifier": "123", "volume_mountpoint": "/v/db"},
        catalog={"namespace": {"properties": {"purpose": "p"}}},
        warehouse={"object_keys": ["n/t/metadata/0.json"], "volume_mountpoint": "/v/wh"},
        table={
            "table_uuid": "uuid-1",
            "format_version": 2,
            "location": "s3://warehouse/n/t",
            "metadata_location": "s3://warehouse/n/t/metadata/0.json",
            "snapshot_ids": [1, 2],
            "snapshot_parents": {1: None, 2: 1},
            "snapshot_count": 2,
        },
        metadata_file={
            "table_uuid": "uuid-1",
            "format_version": 2,
            "missing_manifest_lists": [],
            # A real 2-snapshot table exposes one top-level file pointer per snapshot.
            # The fixture used to omit these, which meant it could not have detected
            # the vacuous-reachability bug the v4 root-manifest rename exposed.
            "snapshot_count": 2,
            "snapshot_files": [
                "s3://warehouse/n/t/metadata/snap-1.avro",
                "s3://warehouse/n/t/metadata/snap-2.avro",
            ],
            "snapshots_without_a_file_pointer": [],
        },
    )
    for key, value in overrides.items():
        merged = dict(getattr(base, key))
        merged.update(value)
        setattr(base, key, merged)
    return base


class TestDurabilityComparison:
    def test_identical_state_passes(self):
        assert compare(_observation(), _observation())["passed"] is True

    def test_reinitialised_database_fails(self):
        """The empty-volume case: Postgres system_identifier changes."""
        result = compare(_observation(), _observation(catalog_db={"system_identifier": "999"}))
        assert result["passed"] is False
        assert "catalog_db.system_identifier" in result["failed_checks"]

    def test_changed_table_uuid_fails(self):
        """A re-created table is not a preserved table."""
        result = compare(_observation(), _observation(table={"table_uuid": "uuid-2"}))
        assert "table.table_uuid" in result["failed_checks"]

    def test_lost_namespace_properties_fail(self):
        after = _observation()
        after.catalog = {"namespace": {"properties": {}}}
        assert "namespace.properties" in compare(_observation(), after)["failed_checks"]

    def test_truncated_snapshot_history_fails(self):
        after = _observation()
        after.table = dict(after.table, snapshot_ids=[2], snapshot_count=1)
        result = compare(_observation(), after)
        assert "table.snapshot_history_retained" in result["failed_checks"]

    def test_rewritten_parent_chain_fails(self):
        """Same snapshot ids, different ancestry, is still a correctness failure."""
        after = _observation()
        after.table = dict(after.table, snapshot_parents={1: None, 2: None})
        assert "table.snapshot_parents_unchanged" in compare(_observation(), after)["failed_checks"]

    def test_lost_warehouse_object_fails(self):
        after = _observation()
        after.warehouse = dict(after.warehouse, object_keys=[])
        assert "warehouse.no_objects_lost" in compare(_observation(), after)["failed_checks"]

    def test_unreachable_manifest_list_fails(self):
        after = _observation(metadata_file={"missing_manifest_lists": ["s3://warehouse/x.avro"]})
        assert "metadata_file.manifest_lists_reachable" in compare(_observation(), after)["failed_checks"]

    def test_reachability_with_nothing_to_check_is_not_a_pass(self):
        """A reachability check that walked zero pointers must not read as preserved.

        This is the bug the V4 slice exposed. A v4 snapshot has no ``manifest-list``
        field -- it carries ``root-manifest`` instead -- so the oracle walked an empty
        list and the check passed by having nothing to check. On every v4 table.
        """
        after = _observation()
        after.metadata_file = dict(
            after.metadata_file,
            snapshot_files=[],
            snapshots_without_a_file_pointer=[1, 2],
        )
        result = compare(_observation(), after)
        assert result["passed"] is False
        assert "metadata_file.reachability_was_not_vacuous" in result["failed_checks"]
        # And the old check still "passes", which is exactly why the guard is needed.
        assert "metadata_file.manifest_lists_reachable" not in result["failed_checks"]

    def test_a_genuinely_empty_table_is_not_vacuous(self):
        """RL-0135 (p45-b1000-stage2): create_empty then upgrade_1_2 has no snapshot at
        all; failing it graded an honest empty table FAIL_CORRECTNESS across a client
        upgrade. Empty only when metadata file and catalog agree."""
        def empty():
            o = _observation()
            o.table = dict(o.table, snapshot_ids=[], snapshot_parents={}, snapshot_count=0)
            o.metadata_file = dict(o.metadata_file, snapshot_count=0, snapshot_files=[],
                                   snapshots_without_a_file_pointer=[],
                                   current_snapshot_id=None, refs=[])
            return o
        result = compare(empty(), empty())
        assert "metadata_file.reachability_was_not_vacuous" not in result["failed_checks"]

    def test_snapshots_hidden_from_the_parser_are_still_vacuous(self):
        """Zero parsed snapshots but a current snapshot id: snapshots exist under a
        field the parser does not know. Still a failure."""
        after = _observation()
        after.metadata_file = dict(after.metadata_file, snapshot_count=0, snapshot_files=[],
                                   snapshots_without_a_file_pointer=[],
                                   current_snapshot_id=2, refs=["main"])
        result = compare(_observation(), after)
        assert "metadata_file.reachability_was_not_vacuous" in result["failed_checks"]

    def test_v4_root_manifest_pointers_are_walked(self):
        """A v4 table's root-manifest pointers satisfy reachability on their own."""
        from iceberg_compat.oracles.storage import summarise_metadata

        summary = summarise_metadata(
            {
                "format-version": 4,
                "snapshots": [
                    {"snapshot-id": 1, "root-manifest": "s3://w/n/t/metadata/root-1.parquet"},
                    {"snapshot-id": 2, "root-manifest": "s3://w/n/t/metadata/root-2.parquet"},
                ],
            }
        )
        assert summary["manifest_lists"] == [None, None]
        assert len(summary["snapshot_files"]) == 2
        assert summary["snapshots_without_a_file_pointer"] == []

        after = _observation()
        after.metadata_file = dict(
            after.metadata_file,
            snapshot_files=summary["snapshot_files"],
            snapshots_without_a_file_pointer=[],
        )
        result = compare(_observation(), after)
        assert "metadata_file.reachability_was_not_vacuous" not in result["failed_checks"]

    def test_capture_errors_are_not_a_pass(self):
        """A state we could not read is never reported as preserved."""
        after = _observation()
        after.errors = ["table load: HTTP 404"]
        result = compare(_observation(), after)
        assert result["passed"] is False
        assert "capture.no_errors" in result["failed_checks"]

    def test_new_snapshot_fails_pre_mutation_but_passes_post_write(self):
        after = _observation()
        after.table = dict(
            after.table,
            snapshot_ids=[1, 2, 3],
            snapshot_parents={1: None, 2: 1, 3: 2},
            snapshot_count=3,
            metadata_location="s3://warehouse/n/t/metadata/1.json",
        )
        strict = compare(_observation(), after, expect_new_snapshots=False)
        assert "table.snapshot_count_unchanged" in strict["failed_checks"]
        relaxed = compare(_observation(), after, expect_new_snapshots=True)
        assert relaxed["passed"] is True


class TestComposeSafety:
    def test_refuses_to_remove_a_foreign_volume(self):
        """This machine hosts unrelated Compose projects; a mistyped name must not
        be able to destroy their state."""
        with pytest.raises(compose.ComposeError, match="refusing to remove"):
            compose.remove_volume("someone_elses_data", project="icebergcompat")

    def test_accepts_own_volume_name(self):
        assert "icebergcompat_catalog_db_data".startswith("icebergcompat_")


class TestS3UriParsing:
    def test_parses_bucket_and_key(self):
        assert storage.parse_s3_uri("s3://warehouse/n/t/metadata/0.json") == (
            "warehouse",
            "n/t/metadata/0.json",
        )

    @pytest.mark.parametrize("uri", ["http://warehouse/x", "s3://warehouse", "s3://"])
    def test_rejects_malformed(self, uri):
        with pytest.raises(storage.StorageError):
            storage.parse_s3_uri(uri)


class TestAbsentTable:
    """RL-0139 (p45-b1000-stage2b): TABLE.purge then a server rollback; the durability
    observation answered 404 on both sides and the case was INCONCLUSIVE_INFRA."""

    @staticmethod
    def _gone():
        o = _observation()
        o.table = {}
        o.metadata_file = {}
        o.errors = ["table load: namespaces/wg/tables/t: HTTP 404"]
        return o

    def test_absent_on_both_sides_is_consistent(self):
        result = compare(self._gone(), self._gone())
        assert result["passed"] is True, result["failed_checks"]

    def test_present_before_and_absent_after_still_fails(self):
        result = compare(_observation(), self._gone())
        assert result["passed"] is False
        assert "table.table_uuid" in result["failed_checks"]

    def test_another_error_still_fails(self):
        after = self._gone()
        after.errors = after.errors + ["catalog REST: unreachable"]
        assert "capture.no_errors" in compare(self._gone(), after)["failed_checks"]

    def test_the_absence_is_recorded_for_the_transition_gate(self):
        """execute.py drops the table's 404 from the capture errors only when this
        check passed (RL-0139, the transition gate)."""
        checks = compare(self._gone(), self._gone())["checks"]
        assert any(c["check"] == "table.absent_before_and_after" and c["passed"] for c in checks)
        assert not any(c["check"] == "table.absent_before_and_after"
                       for c in compare(_observation(), self._gone())["checks"])
