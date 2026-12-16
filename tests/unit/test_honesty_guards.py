"""Tests that the harness cannot report something it has not established.

These are the ones that matter most. The research package repeatedly requires that
no unrun, blocked or unknown obligation may surface as a pass
(``correctness_verdicts.json#/support_rule``, handover section 7 gate 10), so the
invariant is tested, not just documented.
"""

from __future__ import annotations

import json

import pytest

from iceberg_compat.model.pins import (
    LEDGER_ONLY_STATUSES,
    Artifact,
    ReleasePin,
    Role,
    Status,
    canonical_json,
)
from iceberg_compat.reports import blockers
from iceberg_compat.services import attest, maven, registry


class TestBlockedPinsCannotLie:
    def test_blocked_pin_requires_a_reason(self):
        with pytest.raises(ValueError, match="requires a blocker_reason"):
            ReleasePin(
                role=Role.SERVER,
                iceberg_version="1.12.0",
                status=Status.BLOCKED_ARTIFACT,
            )

    def test_resolved_pin_must_not_carry_a_blocker(self):
        with pytest.raises(ValueError, match="must not"):
            ReleasePin(
                role=Role.SERVER,
                iceberg_version="1.10.1",
                status=Status.RESOLVED,
                image_ref="repo@sha256:abc",
                blocker_reason="leftover",
            )

    def test_resolved_pin_needs_an_actual_artifact(self):
        """A pin with nothing hashed or digested is not a pin."""
        with pytest.raises(ValueError, match="digest-pinned image or at least one hashed"):
            ReleasePin(
                role=Role.CLIENT,
                iceberg_version="1.11.0",
                status=Status.RESOLVED,
            )

    @pytest.mark.parametrize("status", sorted(LEDGER_ONLY_STATUSES, key=lambda s: s.value))
    def test_no_ledger_status_is_executable(self, status):
        pin = ReleasePin(
            role=Role.SERVER,
            iceberg_version="1.12.0",
            status=status,
            blocker_reason="not available",
        )
        assert pin.is_executable is False


class TestBlockedGateCannotBeAPass:
    def test_blocked_v4_marked_as_pass_is_rejected(self):
        lockfile = {
            "experimental_v4": {"status": "BLOCKED_ARTIFACT", "is_pass": True},
            "axes": {},
        }
        with pytest.raises(AssertionError, match="can never be a pass"):
            blockers.assert_no_blocked_pass(lockfile)

    def test_resolved_v4_marked_as_pass_is_also_rejected(self):
        """The guard must not depend on the lane being blocked.

        Its earlier form only fired when the status was BLOCKED_*, so building the
        pinned-main artifacts would have quietly disabled it -- the protection would
        have disappeared at exactly the moment V4 work became executable.
        """
        lockfile = {
            "experimental_v4": {"status": "RESOLVED", "is_pass": True},
            "axes": {},
        }
        with pytest.raises(AssertionError, match="can never be a pass"):
            blockers.assert_no_blocked_pass(lockfile)

    def test_blocked_pin_marked_executable_is_rejected(self):
        lockfile = {
            "axes": {
                "iceberg_catalog_server_release": [
                    {
                        "iceberg_version": "1.12.0",
                        "status": "BLOCKED_ARTIFACT",
                        "is_executable": True,
                    }
                ]
            }
        }
        with pytest.raises(AssertionError, match="reported as executable"):
            blockers.assert_no_blocked_pass(lockfile)

    def test_real_lockfile_passes_the_guard(self, repo_root):
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        blockers.assert_no_blocked_pass(lockfile)
        v4 = lockfile["experimental_v4"]
        assert v4["is_pass"] is False
        # The gate wording has now changed twice -- first when measurement showed
        # stable releases support format 4, then when the pinned-main artifacts were
        # built. Asserting on its text just tracked the wording, so the invariant is
        # asserted directly instead: the lane is experimental and never a pass.
        assert v4["lane"] == "experimental"

    def test_blockers_are_reported_not_dropped(self, repo_root):
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        found = list(blockers.iter_blockers(lockfile))
        subjects = {b["subject"] for b in found}
        # Resolving the pinned-main artifacts cleared the lane-level blocker. The
        # per-feature ones it did not clear must still be reported, or artifact
        # resolution would read as feature coverage.
        assert any(s.startswith("experimental_v4 (format 4)") for s in subjects), subjects
        for blocker in found:
            assert blocker["reason"], f"{blocker['subject']} has no reason recorded"

    def test_unimplemented_upstream_is_not_counted_as_a_harness_blocker(self, repo_root):
        """A feature Iceberg has not built is not a gap in our coverage."""
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        found = list(blockers.iter_blockers(lockfile))
        upstream = [b for b in found if b.get("not_a_harness_blocker")]
        assert upstream, "unimplemented-upstream obligations must still be retained"
        for blocker in upstream:
            assert blocker["status"] == "NOT_A_HARNESS_BLOCKER"
            assert not blocker["status"].startswith("BLOCKED")


class TestOracleRejectsWrongData:
    """A deliberately wrong expectation must fail. handover gate 7 requires this."""

    def test_correct_rows_match(self):
        expected = attest.expected_base_rows()
        assert attest.compare_rows(expected, list(expected))["match"] is True

    def test_wrong_value_fails(self):
        expected = attest.expected_base_rows()
        actual = [dict(row) for row in expected]
        actual[0]["v"] = 11  # was 10
        result = attest.compare_rows(expected, actual)
        assert result["match"] is False
        assert result["missing"] and result["unexpected"]

    def test_null_is_not_a_string(self):
        """note=NULL must not compare equal to note='NULL'."""
        expected = attest.expected_base_rows()
        actual = [dict(row) for row in expected]
        assert actual[1]["note"] is None
        actual[1]["note"] = "NULL"
        assert attest.compare_rows(expected, actual)["match"] is False

    def test_missing_row_fails(self):
        expected = attest.expected_base_rows()
        assert attest.compare_rows(expected, expected[:-1])["match"] is False

    def test_duplicate_row_fails(self):
        """Multiset semantics: duplicates count. Iceberg ids are not unique keys."""
        expected = attest.expected_base_rows()
        assert attest.compare_rows(expected, expected + [expected[0]])["match"] is False

    def test_base_fixture_uses_two_commits(self):
        """fixtures.json 'base': 'Write at least two separate commits'."""
        assert len(attest.BASE_COMMIT_BATCHES) >= 2
        sql = attest.base_fixture_sql("n", "t", 2)
        assert sql.count("INSERT INTO") == len(attest.BASE_COMMIT_BATCHES)

    def test_format_version_is_explicit(self):
        """RESEARCH.md: 'Format versions must be explicitly chosen, not defaults.'"""
        assert "'format-version'='3'" in attest.base_fixture_sql("n", "t", 3)

    def test_sql_literals_are_escaped(self):
        assert attest._sql_literal("o'brien") == "'o''brien'"
        assert attest._sql_literal(None) == "NULL"


class TestChecksumVerification:
    def test_strongest_checksum_is_preferred(self):
        artifact = Artifact(
            coordinate="g:a:1", url="https://example/a.jar", sha1="aa", sha256="bb", sha512="cc"
        )
        assert artifact.strongest() == ("sha512", "cc")

    def test_sha1_only_artifact_still_verifiable(self):
        """Maven Central publishes only sha1/md5 for some artifacts."""
        artifact = Artifact(coordinate="g:a:1", url="https://example/a.jar", sha1="aa")
        assert artifact.strongest() == ("sha1", "aa")

    def test_unverifiable_artifact_has_no_checksum(self):
        assert Artifact(coordinate="g:a:1", url="https://example/a.jar").strongest() is None

    def test_wrong_hash_fails_download(self, tmp_path, monkeypatch):
        """A hash mismatch must raise, never warn."""
        target = tmp_path / "a.jar"
        target.write_bytes(b"wrong content")
        artifact = Artifact(
            coordinate="g:a:1",
            url="https://example.invalid/a.jar",
            sha256="0" * 64,
        )
        # Existing file does not match, so a download is attempted and fails closed.
        with pytest.raises(maven.ArtifactUnavailable):
            maven.download_verified(artifact, target)

    def test_malformed_coordinate_is_blocked_not_crash(self):
        with pytest.raises(maven.ArtifactUnavailable):
            maven.coordinate_to_url("not-a-coordinate")


class TestNoFloatingTags:
    def test_resolved_lockfile_has_no_floating_references(self, repo_root):
        """Every image reference in the lockfile must be digest-pinned."""
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        refs = [
            entry["image_ref"]
            for entry in lockfile["supporting_infrastructure"]["images"].values()
            if entry.get("image_ref")
        ]
        assert refs, "expected supporting images in the lockfile"
        for ref in refs:
            assert "@sha256:" in ref, f"{ref} is not digest-pinned"
            assert not ref.endswith(":latest")

    def test_published_server_pins_are_digest_pinned(self, repo_root):
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        for pin in lockfile["axes"]["iceberg_catalog_server_release"]:
            if pin["status"] != "RESOLVED":
                continue
            source = (pin.get("dependency_lock") or {}).get("image_source", "")
            if "published" in source:
                assert "@sha256:" in pin["image_ref"]

    def test_library_images_are_namespaced_for_the_registry_api(self):
        assert registry._normalise("postgres") == "library/postgres"
        assert registry._normalise("apache/spark") == "apache/spark"


class TestDeterminism:
    def test_canonical_json_is_order_independent(self):
        assert canonical_json({"b": 1, "a": {"d": 2, "c": 3}}) == canonical_json(
            {"a": {"c": 3, "d": 2}, "b": 1}
        )

    def test_canonical_json_serialises_enums(self):
        assert canonical_json({"s": Status.BLOCKED_ARTIFACT}) == '{"s":"BLOCKED_ARTIFACT"}'


class TestNullVsMissing:
    """Regression: Spark's to_json drops null fields unless told otherwise.

    Observed on client 1.10.1 / server 1.10.1: row (2,a,20,NULL) came back as
    {"id":2,"p":"a","v":20} with `note` absent. The oracle correctly rejected it,
    because a MISSING column is not a NULL column
    (SCENARIO_SPECIFICATION.md section 3: "null vs missing").
    """

    def test_missing_key_does_not_equal_null_value(self):
        expected = [{"id": 2, "p": "a", "v": 20, "note": None}]
        actual = [{"id": 2, "p": "a", "v": 20}]
        assert attest.compare_rows(expected, actual)["match"] is False

    def test_adapter_requests_explicit_nulls(self):
        from iceberg_compat.adapters import spark as spark_adapter

        assert "ignoreNullFields" in spark_adapter.json_row("id")
        assert "'false'" in spark_adapter.json_row("id")

    def test_every_oracle_query_preserves_nulls(self):
        """No to_json in the fixture SQL may omit the options map."""
        sql = attest.base_fixture_sql("n", "t", 2)
        assert sql.count("to_json(") == sql.count("ignoreNullFields")


class TestFixtureChecksCanActuallyFail:
    """A setup check that cannot return False silently admits broken fixtures.

    Caught in review, not by the suite: an edit left
    `return self.sql([...])` in `single_file_fixture`, which returns a truthy
    SqlResult whatever the exit code. Every gate-8 case then believed its fixture
    had been built, and the real failure surfaced much later as a confusing 404
    from the catalog oracle. The error-capture code below it was unreachable.
    """

    def test_single_file_fixture_returns_a_bool(self):
        import inspect

        from iceberg_compat.runner import physical

        source = inspect.getsource(physical.Harness.single_file_fixture)
        assert "return self.sql(" not in source, (
            "single_file_fixture must not return the SqlResult object: it is always "
            "truthy, so the fixture check could never fail"
        )
        assert source.rstrip().endswith("return result.ok")

    def test_a_failing_fixture_is_reported_as_false(self, monkeypatch):
        from iceberg_compat.adapters.spark import SqlResult
        from iceberg_compat.runner import physical

        harness = physical.Harness.__new__(physical.Harness)
        harness.last_fixture_error = []
        monkeypatch.setattr(
            harness, "sql",
            lambda _statements: SqlResult(
                returncode=1, stdout="",
                stderr="java.lang.UnsupportedOperationException: nope\n\tat x.y(Z.java:1)",
                rows=[],
            ),
            raising=False,
        )
        assert physical.Harness.single_file_fixture(harness, "t", 2, "merge-on-read") is False
        # And the reason must be captured, not discarded.
        assert harness.last_fixture_error
        assert any("UnsupportedOperationException" in line
                   for line in harness.last_fixture_error)
        assert not any(line.startswith("at ")
                       for line in harness.last_fixture_error), "stack frames are noise"
