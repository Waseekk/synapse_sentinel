"""Tests for the two mechanisms the system's cost and safety rest on."""

import pytest

from src.core import fingerprint
from src.core.guard import GuardedClient, WriteAttemptBlocked, repo_session
from src.core.redact import redact


# ---------------- fingerprinting ----------------

def test_retry_storm_collapses_to_one_fault():
    """The same fault at different times, rows and run ids is one incident."""
    a = fingerprint.compute(
        pipeline_name="pl_silver_policy",
        activity_name="nb_transform",
        error_code="6002",
        error_message=(
            "Py4JJavaError at 2026-08-13T02:15:44Z: cannot resolve 'premium_amt' "
            "in row 84213, run 3f2a9c11-4b5e-4d8a-9f01-2c3d4e5f6a7b"
        ),
    )
    b = fingerprint.compute(
        pipeline_name="pl_silver_policy",
        activity_name="nb_transform",
        error_code="6002",
        error_message=(
            "Py4JJavaError at 2026-08-13T03:15:44Z: cannot resolve 'premium_amt' "
            "in row 99001, run 8c1d0e22-7a6f-4b3c-8e12-9d4a5b6c7e8f"
        ),
    )
    assert a == b


def test_same_error_different_notebook_stays_separate():
    """Different owners, different tickets — these must not collapse."""
    a = fingerprint.compute(
        pipeline_name="pl_silver_policy", activity_name="nb_a",
        error_code="6002", error_message="AnalysisException: column not found",
    )
    b = fingerprint.compute(
        pipeline_name="pl_gold_claims", activity_name="nb_b",
        error_code="6002", error_message="AnalysisException: column not found",
    )
    assert a != b


def test_distinct_faults_in_same_activity_stay_separate():
    a = fingerprint.compute(
        pipeline_name="pl_x", activity_name="copy",
        error_code="2200", error_message="Conversion failed for column age",
    )
    b = fingerprint.compute(
        pipeline_name="pl_x", activity_name="copy",
        error_code="2200", error_message="Timeout expired connecting to sink",
    )
    assert a != b


# ---------------- redaction ----------------

def test_policy_number_never_reaches_the_model():
    raw = "Conversion failed. value: 'POL-4471902881' for column policy_ref"
    result = redact(raw)
    assert "POL-4471902881" not in result.text
    assert "policy_ref" in result.text          # structure survives
    assert result.redacted_anything


def test_email_and_national_id_removed():
    raw = "Duplicate key for waseekirtefa@gmail.com nid 1990123456789"
    result = redact(raw)
    assert "@" not in result.text
    assert "1990123456789" not in result.text


def test_redaction_preserves_diagnostic_structure():
    raw = "AnalysisException: cannot resolve 'sum_assured' given input columns: [id, dob]"
    result = redact(raw)
    assert "sum_assured" in result.text
    assert "AnalysisException" in result.text


# ---------------- the read-only guarantee ----------------

def test_repo_session_refuses_to_push():
    session = repo_session()
    with pytest.raises(WriteAttemptBlocked):
        session.request("PUT", "https://dev.azure.com/org/proj/_apis/git/repositories/x/pushes")


def test_repo_session_cannot_reach_work_items():
    session = repo_session()
    with pytest.raises(WriteAttemptBlocked):
        session.get("https://dev.azure.com/org/proj/_apis/wit/workitems/1")


def test_synapse_session_blocks_publish_even_though_post_is_allowed():
    """POST is permitted for run-history queries, so the path allowlist does the work."""
    session = GuardedClient(
        name="synapse-read",
        host_suffix="dev.azuresynapse.net",
        allowed_methods=frozenset({"GET", "POST"}),
        allowed_paths=("querypipelineruns", "pipelineruns"),
    )
    with pytest.raises(WriteAttemptBlocked):
        session.post("https://ws.dev.azuresynapse.net/publish/workspace")


def test_session_cannot_be_pointed_at_another_host():
    session = repo_session()
    with pytest.raises(WriteAttemptBlocked):
        session.get("https://attacker.example.com/_apis/git/x")
