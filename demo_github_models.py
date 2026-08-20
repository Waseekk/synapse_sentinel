"""
Live demo: runs the real 2026-08-01 MDFE incident (LLDALPMFBD_CDZ1) through the
actual retrieve -> classify -> diagnose -> suggest -> critic graph, using GitHub
Models as the LLM instead of Azure OpenAI in-tenant.

No live Synapse workspace, ADO project or Postgres required:
  - the failure comes from tests/fixtures/mdfe_lldalpmfbd_cdz1.log, fed through
    SynapseClient.collect() the same way tests/test_ingest_wiring.py does
  - the MDFE config / target schema retrieval is stubbed with synthetic content
    that mirrors what the log implies, so the critic has real identifiers to
    check the model's claims against
  - the repo (Git) lookup and prior-fixes store are stubbed empty

This is demo-only wiring. A real deployment uses Reasoner (Azure OpenAI
in-tenant) as documented in README.md / HANDOFF.md, not this GitHub client.

Setup:
    export GITHUB_TOKEN=<a PAT with "Models" access>
    python demo_github_models.py

Optional env vars:
    GITHUB_MODEL            default "openai/gpt-4o-mini"
    GITHUB_MODELS_BASE_URL  default "https://models.github.ai/inference"

If the default model id or base URL 404s, check the exact values shown on
https://github.com/marketplace/models for your token — GitHub has changed
these before.
"""

from __future__ import annotations

import json
import os
import pathlib
from datetime import UTC, datetime
from unittest.mock import patch

from dotenv import load_dotenv
from openai import OpenAI

from src.agent import graph as agent_graph
from src.agent.nodes import Reasoner
from src.config import Settings
from src.ingest.synapse_client import SynapseClient
from src.models import CodeRef

FIXTURE = pathlib.Path(__file__).parent / "tests" / "fixtures" / "mdfe_lldalpmfbd_cdz1.log"
LOG = FIXTURE.read_text()

RUN = {"runId": "demo-run-1", "pipelineName": "LLDALPMFBD_CDZ1", "runEnd": "2026-08-01T09:37:27Z"}
ACTIVITY = {
    "activityRunId": "demo-act-1",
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

# Stand-ins for what a real MdfeMetadataReader pulls from Postgres (MDFECONFIGS
# row + information_schema). Without these the corpus is empty and the critic
# rejects every identifier, so the demo would only ever show "no verified fix".
MDFE_CONFIG = CodeRef(
    path="MDFECONFIGS[bdp_agent_bd_dataplatform_general]",
    locator="mapping LLDALPMFBD_CDZ1",
    content=json.dumps(
        {
            "mappingId": "LLDALPMFBD_CDZ1",
            "sinkMode": "TRUNCATE_APPEND",
            "primaryKeyColumns": [],
            "sourceFormat": "csv",
            "csvOptions": {"delimiter": "|", "escape": "~", "multiLine": True},
            "targetTable": "silver.dds_al",
        },
        indent=2,
    ),
    source="mdfe_config",
)
TARGET_SCHEMA = CodeRef(
    path="silver.dds_al",
    locator="target schema",
    content=(
        "-- target schema: silver.dds_al\n"
        "DDS_AL_NEWFLD            varchar(50)        NULL\n"
        "DDS_AL_OLDFLD            varchar(120)       NULL\n"
    ),
    source="delta_schema",
)


DELTA_SINK_CELL = CodeRef(
    path="notebooks/dds_al_sink.py",
    locator="delta_sink",
    content=(
        "# activity: delta_sink\n"
        "# Convention: rows failing a sink-schema check are routed to the\n"
        "# mapping's existing rejects table (silver.dds_al_rejects), never\n"
        "# dropped or truncated in place, so ops can requeue them.\n"
        "def transform_and_write(df, target_table):\n"
        "    df = df.select(\n"
        "        col('DDS_AL_NEWFLD').cast('string'),\n"
        "        col('DDS_AL_OLDFLD').cast('string'),\n"
        "    )\n"
        "    (df.write\n"
        "       .format('delta')\n"
        "       .mode('append')\n"
        "       .saveAsTable(target_table))\n"
    ),
    source="git_notebook",
)


class _StubRepo:
    """No ADO Code-Read PAT in this demo — Git-driven lookups return nothing,
    except the one activity the fixture fault actually occurs in. Without a
    real code_ref here the corpus is only config JSON + schema DDL, so the
    model has nowhere safe to anchor a fix and the critic rejects everything.
    """

    def pipeline(self, name):
        return None

    def activity(self, pipeline_name, activity_name):
        if activity_name == "delta_sink":
            return DELTA_SINK_CELL
        return None

    def notebook_cells(self, name):
        return []


class _StubMdfe:
    """Stands in for MdfeMetadataReader — no Postgres MDFE connection here."""

    def mapping_config(self, app_id, mapping_id=None):
        return [MDFE_CONFIG]

    def target_table_for(self, app_id, mapping_id=None):
        return "silver.dds_al"

    def target_schema(self, table):
        return TARGET_SCHEMA


class _StubStore:
    """No Postgres in this demo — no prior-accepted-fix corpus to draw on."""

    def similar_resolved(self, pipeline, category, limit=3):
        return []


class GithubModelsReasoner(Reasoner):
    """Same _json_call contract as Reasoner, pointed at GitHub Models."""

    def __init__(self, settings: Settings, model: str) -> None:
        self.s = settings
        self.s.aoai_deployment = model  # _json_call() reads the model id from here
        self.client = OpenAI(
            base_url=os.environ.get("GITHUB_MODELS_BASE_URL") or "https://models.github.ai/inference",
            api_key=os.environ["GITHUB_TOKEN"],
        )


def _settings() -> Settings:
    return Settings(
        azure_tenant_id="demo", azure_client_id="demo", azure_client_secret="demo",
        synapse_workspace="demo-ws",
        ado_org="demo", ado_project="demo", ado_repo_id="demo",
        ado_read_pat="demo", ado_boards_pat="demo",
        aoai_endpoint="unused", aoai_api_key="unused",
    )


def build_envelope():
    # ConfidentialClientApplication.__init__ does a live tenant-discovery HTTP
    # call; patched out because this demo never needs a real Synapse token.
    with patch("src.ingest.synapse_client.msal.ConfidentialClientApplication"):
        client = SynapseClient(_settings())
    with patch.object(SynapseClient, "failed_pipeline_runs", return_value=[RUN]), \
         patch.object(SynapseClient, "failed_activities", return_value=[ACTIVITY]), \
         patch.object(SynapseClient, "spark_trace", return_value=LOG):
        envelopes = client.collect(
            since=datetime(2026, 8, 1, tzinfo=UTC),
            until=datetime(2026, 8, 1, 10, tzinfo=UTC),
        )
    return envelopes[0]


def main() -> None:
    load_dotenv()  # reads .env in this directory, e.g. GITHUB_TOKEN=...
    if not os.environ.get("GITHUB_TOKEN"):
        raise SystemExit("set GITHUB_TOKEN in .env (see .env.example) first")

    settings = _settings()
    env = build_envelope()

    print(f"Incident:       {env.pipeline_name} / {env.activity_name}")
    print(f"Fingerprint:    {env.fingerprint}")
    print(f"Severity floor: {env.severity_floor}  (destructive_before_failure={env.destructive_before_failure})")
    print()

    reasoner = GithubModelsReasoner(
        settings, model=os.environ.get("GITHUB_MODEL") or "openai/gpt-4o-mini"
    )
    graph = agent_graph.build(settings, _StubRepo(), _StubStore(), _StubMdfe(), reasoner=reasoner)
    result = graph.invoke({"envelope": env})

    diagnosis = result["diagnosis"]
    suggestion = result.get("suggestion")

    print("== Diagnosis ==")
    print(f"category: {diagnosis.category}  severity: {diagnosis.severity}  confidence: {diagnosis.confidence}")
    print(diagnosis.root_cause)
    print()

    if suggestion:
        print("== Suggestion ==")
        print(f"verified: {suggestion.verified}")
        print(suggestion.summary)
        print()
        print(suggestion.diff or "(no diff — critic did not verify a fix)")
        if suggestion.critic_notes:
            print(f"\ncritic notes: {suggestion.critic_notes}")


if __name__ == "__main__":
    main()
