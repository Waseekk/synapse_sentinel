"""
Regression test for a gap a code review found: core/log_context.py's
severity-floor extraction and the MDFE identifier signals were fully built and
unit-tested against the fixture log in isolation, but SynapseClient.collect()
never called them, so an ErrorEnvelope's severity_floor/mdfe_* fields were
always empty in production. This pins collect() to actually populate them.
"""

from __future__ import annotations

import pathlib
from datetime import UTC, datetime
from unittest.mock import patch

from src.config import Settings
from src.ingest.synapse_client import SynapseClient

LOG = (pathlib.Path(__file__).parent / "fixtures" / "mdfe_lldalpmfbd_cdz1.log").read_text()

RUN = {
    "runId": "run-1",
    "pipelineName": "LLDALPMFBD_CDZ1",
    "runEnd": "2026-08-01T09:37:27Z",
}
ACTIVITY = {
    "activityRunId": "act-1",
    "activityName": "delta_sink",
    "activityType": "SynapseNotebook",
    "activityRunEnd": "2026-08-01T09:37:27Z",
    "error": {
        "errorCode": "DELTA_EXCEED_CHAR_VARCHAR_LIMIT",
        "message": (
            "Exceeds char/varchar type length limitation. "
            "Failed check: (isnull('DDS_AL_NEWFLD') OR (length('DDS_AL_NEWFLD') <= 50))."
        ),
        "failureType": "UserError",
    },
    "output": {"livyId": "livy-1"},
    "input": {"sparkPool": "pool1"},
}


def _settings() -> Settings:
    return Settings(
        azure_tenant_id="tenant", azure_client_id="client", azure_client_secret="secret",
        synapse_workspace="ws",
        ado_org="org", ado_project="proj", ado_repo_id="repo",
        ado_read_pat="read", ado_boards_pat="boards",
        aoai_endpoint="https://aoai.example/", aoai_api_key="key",
    )


def _client() -> SynapseClient:
    # ConfidentialClientApplication.__init__ does a live tenant-discovery HTTP
    # call; collect() is exercised here entirely through the patched methods
    # below, so the real MSAL app is never needed.
    with patch("src.ingest.synapse_client.msal.ConfidentialClientApplication"):
        return SynapseClient(_settings())


def test_collect_wires_severity_floor_and_mdfe_ids_onto_the_envelope():
    client = _client()
    since = datetime(2026, 8, 1, tzinfo=UTC)
    until = datetime(2026, 8, 1, 10, tzinfo=UTC)

    with patch.object(SynapseClient, "failed_pipeline_runs", return_value=[RUN]), \
         patch.object(SynapseClient, "failed_activities", return_value=[ACTIVITY]), \
         patch.object(SynapseClient, "spark_trace", return_value=LOG):
        envelopes = client.collect(since=since, until=until)

    assert len(envelopes) == 1
    env = envelopes[0]

    assert env.severity_floor == "critical"
    assert env.destructive_before_failure is True
    assert env.mdfe_app_id == "bdp_agent_bd_dataplatform_general"
    assert env.mdfe_mapping_id == "LLDALPMFBD_CDZ1"
    assert env.log_context is not None
    assert "DESTRUCTIVE OPERATION COMMITTED" in env.log_context


def test_no_trace_leaves_severity_floor_unset_rather_than_guessing():
    """No second-hop trace was fetched (e.g. non-notebook activity): there is
    no preceding-events window to read, so the floor must stay unset instead
    of being derived from the single-line error message."""
    client = _client()
    since = datetime(2026, 8, 1, tzinfo=UTC)
    until = datetime(2026, 8, 1, 10, tzinfo=UTC)

    activity = {**ACTIVITY, "activityType": "Copy"}  # no spark_trace hop for this type

    with patch.object(SynapseClient, "failed_pipeline_runs", return_value=[RUN]), \
         patch.object(SynapseClient, "failed_activities", return_value=[activity]):
        envelopes = client.collect(since=since, until=until)

    env = envelopes[0]
    assert env.severity_floor is None
    assert env.destructive_before_failure is False
    assert env.log_context is None
