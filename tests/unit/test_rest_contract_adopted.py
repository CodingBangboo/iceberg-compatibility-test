"""O2: REST.BAD_REQUEST_IS_400 graded on adopted formats (V1-V3)."""

from __future__ import annotations

import json

import pytest

from iceberg_compat.runner import rest_contract_adopted as adopted
from iceberg_compat.runner import v4_verdicts as v

HTML_500 = ("<html><head><title>Error 500 java.lang.UnsupportedOperationException: "
            "Cannot convert metadata update action to json: no-such-update</title>")
ICEBERG_400 = json.dumps({"error": {"message": "bad", "type": "BadRequestException",
                                    "code": 400}})
ABORTED = {"outcome": v.ABORTED}
CLEAN = {"mutated": False}


def grade(**kw):
    base = dict(status=500, body=HTML_500, content_type="text/html",
                reconciliation=ABORTED, mutation=CLEAN)
    base.update(kw)
    return v.grade_rest_contract_http(**base)


def test_500_html_for_an_invalid_body_is_a_compatibility_failure():
    out = grade()
    assert out["verdict"] == v.FAIL_COMPATIBILITY
    assert out["server_parse_failure_evident"] is True
    assert out["contract_violations"][0]["contract"] == "REST.BAD_REQUEST_IS_400"


def test_400_with_an_iceberg_error_body_conforms():
    out = grade(status=400, body=ICEBERG_400, content_type="application/json")
    assert out["verdict"] == v.PASS_SUPPORTED
    assert "not support for any table feature" in out["reason"]


@pytest.mark.parametrize("status, body", [(422, ICEBERG_400), (400, "<html>bad</html>")])
def test_other_4xx_or_a_non_iceberg_body_still_violates(status, body):
    assert grade(status=status, body=body)["verdict"] == v.FAIL_COMPATIBILITY


def test_a_committed_invalid_request_is_unsafe():
    assert grade(mutation={"mutated": True})["verdict"] == v.FAIL_UNSAFE_REJECTION


def test_unestablished_state_is_inconclusive_never_a_verdict():
    assert grade(mutation={"mutated": None})["verdict"] == v.INCONCLUSIVE_COMMIT
    assert grade(mutation=None)["verdict"] == v.INCONCLUSIVE_COMMIT


def test_v4_format_is_refused_here(monkeypatch):
    """V4 has its own lane; this module grades adopted formats only."""
    monkeypatch.setattr(adopted.jars_service, "classpath", lambda d, c: "cp")
    from iceberg_compat.services.state import StackContext
    with pytest.raises(ValueError, match="not adopted"):
        adopted.run(StackContext(project="p", rest_url="http://x", server_release="1.12.0"),
                    jars_dir=None, client="1.12.0", formats=(4,))


def test_v4_shaped_probe_is_not_used_on_adopted_formats():
    assert "v4_snapshot_without_manifest_list" not in adopted.ADOPTED_PROBES
    assert set(adopted.ADOPTED_PROBES) <= set(adopted.probe.PROBES)
