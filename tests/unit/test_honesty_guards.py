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

    def test_dockerfile_base_images_are_digest_pinned(self, repo_root):
        """The rule was enforced on the lockfile but not on our own Dockerfiles.

        These `FROM` lines decide the JDK a catalog server is BUILT with and RUNS on.
        A floating one means a rebuild elsewhere can produce a different runtime --
        precisely what gate 10 reproducibility is supposed to exclude, and the sort of
        gap that only shows up when someone else runs the build.
        """
        import re

        dockerfiles = sorted(repo_root.glob("infra/**/Dockerfile"))
        assert dockerfiles, "expected Dockerfiles under infra/"
        floating = []
        for path in dockerfiles:
            for number, line in enumerate(path.read_text().splitlines(), 1):
                match = re.match(r"\s*FROM\s+(?:--\S+\s+)*(\S+)", line)
                if not match:
                    continue
                ref = match.group(1)
                # `scratch` has no digest, and a later stage may name an earlier one.
                if ref == "scratch" or "/" not in ref and ":" not in ref:
                    continue
                if "@sha256:" not in ref:
                    floating.append(f"{path.relative_to(repo_root)}:{number}: {ref}")
        assert not floating, "floating base images:\n  " + "\n  ".join(floating)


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


class TestControlCatalogIsNotAVersionAxis:
    """The second REST implementation is a control. If it ever becomes an axis the
    64-cell census silently inflates and every coverage claim built on it is wrong."""

    def test_control_catalog_is_registered_as_infrastructure(self, repo_root):
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        images = lockfile["supporting_infrastructure"]["images"]
        assert "control_catalog" in images, (
            "the second REST implementation must be pinned like any other dependency"
        )
        assert "@sha256:" in images["control_catalog"]["image_ref"]

    def test_control_catalog_is_absent_from_both_axes(self, repo_root):
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        for axis in lockfile["axes"].values():
            for pin in axis:
                blob = json.dumps(pin).lower()
                assert "lakekeeper" not in blob, (
                    "the control catalog leaked into a version axis; scope.json "
                    "declares exactly two axes"
                )

    def test_census_is_unchanged_by_the_control(self, repo_root):
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        counts = lockfile["counts"]
        assert counts["client_candidates"] == 4
        assert counts["server_candidates"] == 4
        assert counts["configuration_obligations"] == 64

    def test_control_services_do_not_start_by_default(self, repo_root):
        """`docker compose up` must stay the Quickstart-shaped deliverable."""
        import re

        text = (repo_root / "infra" / "compose" / "docker-compose.yml").read_text()
        for service in ("rest-b", "control-catalog", "control-catalog-migrate",
                        "control-catalog-initdb"):
            block = re.search(
                rf"^  {re.escape(service)}:\n((?:    .*\n|\n)*)", text, re.M
            )
            assert block, f"{service} not found in the compose file"
            assert "profiles: [control]" in block.group(1), (
                f"{service} must be behind the `control` profile, or a plain "
                "`docker compose up` silently starts a second catalog"
            )


class TestAttributionNeverOutrunsItsEvidence:
    """Verdict and attribution are separate axes. A reproduced failure stays a
    failure; what may be *claimed* about its generality depends on the control."""

    @staticmethod
    def _reproduced_evidence(**extra):
        cells = [
            {"cell": "client 1.10.1 x server 1.10.1", "is_same_version_control": True,
             "verdict": "NOT_REPRODUCED"},
            {"cell": "client 1.12.0 x server 1.12.0", "is_same_version_control": True,
             "verdict": "NOT_REPRODUCED"},
            {"cell": "client 1.10.1 x server 1.12.0", "is_same_version_control": False,
             "verdict": "REPRODUCED", "ordinary_operations": {"ok": True}},
        ]
        evidence = {
            "cells": cells,
            "server_path_probes": {
                "1.10.1": {"forms": {"unit_separator_ns":
                                     {"suspicious_path_character": False}}},
                "1.12.0": {"forms": {"unit_separator_ns":
                                     {"suspicious_path_character": True}}},
            },
            "jdbc_control": {"setup_ok": True, "metadata_tables_failed": []},
        }
        evidence.update(extra)
        return evidence

    def test_without_a_second_implementation_attribution_stays_unresolved(self):
        from iceberg_compat.runner import metadata_tables

        result = metadata_tables.classify(self._reproduced_evidence())
        assert result["verdict"] == "FAIL_COMPATIBILITY"
        assert result["attribution"]["status"] == "UNRESOLVED"
        assert result["attribution"]["layer"] is None

    def test_a_control_that_failed_to_start_is_not_evidence(self):
        from iceberg_compat.runner import metadata_tables

        result = metadata_tables.classify(self._reproduced_evidence(
            second_rest_implementation={"available": False, "error": "unreachable"},
        ))
        assert result["attribution"]["status"] == "UNRESOLVED", (
            "a control that never started must never read as a result"
        )

    def test_second_implementation_accepting_attributes_to_the_fixture(self):
        from iceberg_compat.runner import metadata_tables

        result = metadata_tables.classify(self._reproduced_evidence(
            second_rest_implementation={
                "available": True, "usable_as_control": True, "setup_ok": True,
                "metadata_tables_failed": [],
            },
        ))
        assert result["attribution"]["status"] == "RESOLVED"
        assert result["attribution"]["layer"] == "apache_rest_fixture_http_layer"

    def test_learning_the_cause_never_downgrades_the_verdict(self):
        """The whole point of the guard. Discovering that the fixture's HTTP layer is
        responsible explains the failure; it does not make the cell pass."""
        from iceberg_compat.runner import metadata_tables

        result = metadata_tables.classify(self._reproduced_evidence(
            second_rest_implementation={
                "available": True, "usable_as_control": True, "setup_ok": True,
                "metadata_tables_failed": [],
            },
        ))
        assert result["verdict"] == "FAIL_COMPATIBILITY"
        assert result["verdict"] not in ("PASS_SUPPORTED", "PASS_EXPECTED_REJECTION",
                                         "BLOCKED_FIXTURE", "NOT_APPLICABLE")

    def test_second_implementation_rejecting_generalises_the_finding(self):
        from iceberg_compat.runner import metadata_tables

        result = metadata_tables.classify(self._reproduced_evidence(
            second_rest_implementation={
                "available": True, "usable_as_control": True, "setup_ok": True,
                "metadata_tables_failed": ["snapshots"],
            },
        ))
        assert result["attribution"]["layer"] == "iceberg_rest_protocol_or_request_shape"
        assert not any("one demonstrably does not" in c
                       for c in result["not_claimed"])

    def test_a_control_advertising_its_own_separator_is_rejected_as_invalid(self):
        """If the control advertises `namespace-separator`, the old client never sends
        %1F to it and the comparison is between two different requests."""
        from iceberg_compat.runner import metadata_tables

        result = metadata_tables.classify(self._reproduced_evidence(
            second_rest_implementation={
                "available": True, "usable_as_control": False,
                "note": "advertises a namespace-separator override",
            },
        ))
        assert result["attribution"]["status"] == "UNRESOLVED"


class TestMultiRegistryResolution:
    def test_only_docker_hub_gets_the_library_shorthand(self):
        assert registry._normalise("postgres", "docker.io") == "library/postgres"
        assert registry._normalise("catalog", "quay.io") == "catalog"

    def test_a_repository_path_is_not_mistaken_for_a_host(self):
        assert registry.split_host("apache/spark") == ("docker.io", "apache/spark")
        assert registry.split_host("postgres") == ("docker.io", "postgres")
        assert registry.split_host("quay.io/lakekeeper/catalog") == (
            "quay.io", "lakekeeper/catalog"
        )

    def test_an_unknown_registry_is_blocked_not_guessed(self):
        with pytest.raises(registry.ImageUnavailable):
            registry.resolve_digest("gcr.io/some/image", "v1")


class TestFrozenPinsSurviveRegeneration:
    """Regenerating the lockfile must not quietly un-resolve anything.

    `resolve` used to take the frozen apache/iceberg main commit only from a command
    line flag. Running it without the flag silently dropped the pinned-main client and
    server artifacts and reverted the V4 lane to BLOCKED_ARTIFACT -- a *less* resolved
    lockfile from the same committed inputs, with no warning. A pin we have already
    frozen must be read back from durable state, not retyped by hand.
    """

    def test_the_frozen_main_commit_is_read_from_built_images(self, repo_root):
        from iceberg_compat.cli import _frozen_main_commit

        commit = _frozen_main_commit(repo_root / "infra" / "server" / "built-images.json")
        assert commit and len(commit) == 40, commit

    def test_missing_built_images_is_none_not_a_crash(self, tmp_path):
        from iceberg_compat.cli import _frozen_main_commit

        assert _frozen_main_commit(tmp_path / "absent.json") is None

    def test_pinned_main_artifacts_are_registered_in_the_lockfile(self, repo_root):
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        v4 = lockfile["experimental_v4"]
        pins = v4.get("pinned_main_artifacts") or {}
        assert pins.get("client", {}).get("status") == "RESOLVED", (
            "the pinned-main client artifacts vanished from the lockfile"
        )
        assert pins.get("server", {}).get("status") == "RESOLVED", (
            "the pinned-main server artifacts vanished from the lockfile"
        )
        assert pins.get("is_floating_ref") is False
        assert len(pins.get("source_commit") or "") == 40

    def test_an_unknown_registry_blocks_tag_listing_too(self):
        with pytest.raises(registry.ImageUnavailable):
            registry.list_tags("gcr.io/some/image")


class TestControlSetupFailsClosed:
    """A control that did not actually come up must never read as evidence."""

    def test_a_server_error_is_not_mistaken_for_already_bootstrapped(self, monkeypatch):
        from iceberg_compat.services import control_catalog

        monkeypatch.setattr(control_catalog, "wait_healthy", lambda *a, **k: {"healthy": True})
        monkeypatch.setattr(
            control_catalog, "_request",
            lambda url, method="GET", body=None: (500, "internal error"),
        )
        with pytest.raises(control_catalog.ControlCatalogError):
            control_catalog.ensure_ready(1234)

    def test_already_bootstrapped_is_accepted(self, monkeypatch):
        from iceberg_compat.services import control_catalog

        monkeypatch.setattr(control_catalog, "wait_healthy", lambda *a, **k: {"healthy": True})

        def fake(url, method="GET", body=None):
            if url.endswith("/bootstrap"):
                return 400, '{"error":{"type":"CatalogAlreadyBootstrapped"}}'
            if url.endswith("/warehouse"):
                return 200, json.dumps({"warehouses": [{"name": "compat"}]})
            return 200, json.dumps({"overrides": {}, "defaults": {"prefix": "p"}})

        monkeypatch.setattr(control_catalog, "_request", fake)
        result = control_catalog.ensure_ready(1234)
        assert result["warehouse"] == "compat"
        assert result["steps"][0]["already_bootstrapped"] is True

    def test_a_control_advertising_a_separator_is_flagged_invalid(self, monkeypatch):
        """Were the control to advertise `namespace-separator`, the old client would
        never send it %1F and the comparison would be between two different requests."""
        from iceberg_compat.services import control_catalog

        monkeypatch.setattr(control_catalog, "wait_healthy", lambda *a, **k: {"healthy": True})

        def fake(url, method="GET", body=None):
            if url.endswith("/bootstrap"):
                return 204, ""
            if url.endswith("/warehouse"):
                return 200, json.dumps({"warehouses": [{"name": "compat"}]})
            return 200, json.dumps({"overrides": {"namespace-separator": "%2E"}})

        monkeypatch.setattr(control_catalog, "_request", fake)
        result = control_catalog.ensure_ready(1234)
        assert "control_validity_warning" in result


class TestReconstructionAudit:
    """Gate 10's host-independent half. The audit must be able to FAIL -- the recurring
    defect in this project has been checks that pass without checking anything."""

    def test_every_dependency_has_a_reconstruction_route(self, repo_root):
        from iceberg_compat.reports import provenance

        report = provenance.audit(repo_root)
        assert report["items"], "audit found no dependencies at all"
        assert report["reconstructible"], report["unreconstructible"]
        assert report["counts"].get(provenance.UNRECONSTRUCTIBLE, 0) == 0

    def test_a_floating_base_image_makes_a_server_image_unreconstructible(
        self, repo_root, tmp_path, monkeypatch
    ):
        """The condition that actually existed before the base images were pinned."""
        from iceberg_compat.reports import provenance

        # A throwaway repo shaped like ours, with one floating FROM.
        (tmp_path / "infra" / "server").mkdir(parents=True)
        (tmp_path / "infra" / "jars").mkdir(parents=True)
        (tmp_path / "infra" / "server" / "Dockerfile").write_text(
            "FROM eclipse-temurin:17-jdk AS builder\nFROM azul/zulu-openjdk:17-jre-headless\n"
        )
        (tmp_path / "infra" / "server" / "built-images.json").write_text(json.dumps(
            {"images": {"9.9.9": {"status": "RESOLVED", "image": "x:9.9.9",
                                  "source_tag": "apache-iceberg-9.9.9",
                                  "source_commit": "a" * 40}}}
        ))
        (tmp_path / "infra" / "infrastructure-pins.json").write_text(json.dumps({}))
        (tmp_path / "resolved-lock.json").write_text(json.dumps(
            {"supporting_infrastructure": {"images": {}}}
        ))

        report = provenance.audit(tmp_path)
        assert not report["reconstructible"]
        assert report["answer"] == "yes"
        assert any("not digest-pinned" in i["evidence"]
                   for i in report["unreconstructible"])

    def test_a_server_image_with_no_recorded_source_is_unreconstructible(self, tmp_path):
        from iceberg_compat.reports import provenance

        (tmp_path / "infra" / "server").mkdir(parents=True)
        (tmp_path / "infra" / "jars").mkdir(parents=True)
        (tmp_path / "infra" / "server" / "Dockerfile").write_text(
            "FROM eclipse-temurin:17-jdk@sha256:" + "b" * 64 + "\n"
        )
        (tmp_path / "infra" / "server" / "built-images.json").write_text(json.dumps(
            {"images": {"9.9.9": {"status": "RESOLVED", "image": "x:9.9.9"}}}
        ))
        (tmp_path / "infra" / "infrastructure-pins.json").write_text(json.dumps({}))
        (tmp_path / "resolved-lock.json").write_text(json.dumps(
            {"supporting_infrastructure": {"images": {}}}
        ))

        report = provenance.audit(tmp_path)
        assert not report["reconstructible"]
        assert "no upstream commit or tag recorded" in (
            report["unreconstructible"][0]["evidence"]
        )

    def test_the_audit_does_not_claim_host_independence(self, repo_root):
        """The whole reason U3 was split. Passing this audit must not read as
        clean-machine replay, which still needs a second machine."""
        from iceberg_compat.reports import provenance

        report = provenance.audit(repo_root)
        assert "does NOT establish host independence" in report["scope_limit"]
        assert any("clean-machine replay" in c for c in report["does_not_claim"])


class TestRebuildVerificationActuallyRebuilds:
    """The rebuild script's first version omitted --no-cache. It finished in 18
    seconds with the git fetch and the Gradle build both CACHED, re-tagged existing
    layers, and reported PASS with an identical jar digest -- proving nothing, because
    a clean machine has no layer cache. Same family as every other defect this project
    has found: a check that passes without checking."""

    @staticmethod
    def _script(repo_root):
        path = repo_root / "scripts" / "verify_rebuild.sh"
        assert path.exists(), "scripts/verify_rebuild.sh is missing"
        return path.read_text()

    def test_the_build_disables_the_layer_cache(self, repo_root):
        source = self._script(repo_root)
        assert "--no-cache" in source, (
            "without --no-cache the rebuild reuses this host's layers and tests "
            "the opposite of what it claims"
        )

    def test_it_fails_when_the_build_steps_came_from_cache(self, repo_root):
        """A flag can be removed; the log guard is the backstop."""
        source = self._script(repo_root)
        assert 'grep -B2 "CACHED"' in source
        assert "did not rebuild anything" in source

    def test_it_does_not_overwrite_the_working_image(self, repo_root):
        source = self._script(repo_root)
        assert "rebuild-verify" in source, (
            "the rebuild must go to a separate tag; overwriting the image under test "
            "would destroy it if the build failed"
        )

    def test_cold_deps_mode_verifies_the_cache_was_actually_cold(self, repo_root):
        """Asking for a cold cache without checking it landed is the same defect as
        the missing --no-cache: the claim would rest on a flag, not on evidence."""
        source = self._script(repo_root)
        assert "COLD_DEPS" in source
        assert "services.gradle.org/distributions" in source, (
            "an empty /root/.gradle must fetch the Gradle distribution itself; its "
            "absence proves the mount was warm"
        )
        assert "cold-start claim is unsupported" in source

    def test_cold_deps_does_not_delete_the_shared_cache(self, repo_root):
        """`docker buildx prune` and `docker system prune` would destroy other
        projects' build state, which this repo forbids. A cold run must get a fresh
        cache id instead."""
        source = self._script(repo_root)
        # Only EXECUTED lines matter; the script explains in comments why it does not
        # prune, and an earlier version of this test wrongly matched that prose.
        executed = [
            line for line in source.splitlines()
            if line.strip() and not line.strip().startswith("#")
        ]
        offenders = [l for l in executed if "prune" in l]
        assert not offenders, f"script prunes shared build state: {offenders}"
        assert "GRADLE_CACHE_ID" in source

    def test_it_does_not_assert_bit_identical_output(self, repo_root):
        """Docker builds here are not bit-reproducible. Asserting jar equality would
        make the check fail for a reason that is not a reproducibility defect."""
        source = self._script(repo_root)
        assert "never asserted equal" in source
        assert "not bit-reproducible" in source


class TestArchitectureControlIsNotAnAxis:
    """Running the stack on a second CPU architecture is a reproducibility CONTROL.
    If it ever became a third version axis, the 64-cell census would silently inflate
    and every coverage claim resting on it would be wrong -- the same trap the catalog
    controls had to avoid."""

    def test_census_is_unchanged_by_the_architecture_control(self, repo_root):
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        counts = lockfile["counts"]
        assert counts["configuration_obligations"] == 64
        assert counts["client_candidates"] == 4
        assert counts["server_candidates"] == 4

    def test_the_lockfile_platform_is_still_the_attested_one(self, repo_root):
        """The control lane overrides the platform at render time; it must not change
        what the lockfile attests."""
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        assert lockfile["platform"] == "linux/amd64"

    def test_supporting_images_carry_an_index_digest_for_other_architectures(
        self, repo_root
    ):
        """A control lane needs the multi-arch index digest. Using the platform digest
        would hand Docker an amd64 manifest and ask it to run as arm64."""
        lockfile = json.loads((repo_root / "resolved-lock.json").read_text())
        for name, entry in lockfile["supporting_infrastructure"]["images"].items():
            if entry["status"] != "RESOLVED":
                continue
            assert "@sha256:" in entry["index_ref"], f"{name} index_ref is not pinned"

    def test_a_control_lane_env_announces_itself(self, tmp_path, repo_root):
        """A control lane's .env must say so, or its results could later be mistaken
        for the attested stack's."""
        import argparse

        from iceberg_compat import cli

        out = tmp_path / ".env.control"
        rc = cli.cmd_render_env(argparse.Namespace(
            lock=repo_root / "resolved-lock.json",
            client="1.12.0", server="1.12.0", project="p", rest_port="8281",
            platform="linux/arm64",
            server_image="iceberg-compat/iceberg-rest-fixture:1.12.0-arm64",
            output=out,
        ))
        assert rc == 0
        text = out.read_text()
        assert "CONTROL LANE -- NOT the attested stack" in text
        assert "PLATFORM=linux/arm64" in text

    def test_the_default_render_is_not_marked_as_a_control(self, tmp_path, repo_root):
        import argparse

        from iceberg_compat import cli

        out = tmp_path / ".env.normal"
        rc = cli.cmd_render_env(argparse.Namespace(
            lock=repo_root / "resolved-lock.json",
            client="1.12.0", server="1.12.0", project="p", rest_port="8181",
            output=out,
        ))
        assert rc == 0
        assert "CONTROL LANE" not in out.read_text()
