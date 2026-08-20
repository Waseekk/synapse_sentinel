"""
Second demo scenario, run alongside demo_local_pipeline.py: a plain code
defect (typo'd column reference -> KeyError) instead of the upstream
data-quality overflow in demo_github_models.py.

Why a second scenario: the varchar-overflow fault has no code-level fix that
isn't a data-loss tradeoff (truncate/drop/quarantine), so the critic
correctly withholds a diff for it every time. This one has an unambiguous
one-line fix — the failing cell references 'DDS_AL_YR', the schema and every
other cell spell it 'DDS_AL_YY' — so it's a better demo of the verified-fix
path end to end (error -> explanation -> suggested code).

Setup:
    docker compose up -d postgres
    python demo_code_defect.py
"""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import patch

from dotenv import load_dotenv

from src.agent import graph as agent_graph
from src.core.store import IncidentStore
from src.emit.email import EmailWriter
from src.ingest.synapse_client import SynapseClient
from src.models import CodeRef

from demo_github_models import _settings
from demo_local_pipeline import OpenAIReasoner

RUN = {"runId": "demo-run-2", "pipelineName": "AL_YEARLY_ROLLUP", "runEnd": "2026-08-02T11:04:03Z"}
ACTIVITY = {
    "activityRunId": "demo-act-2",
    "activityName": "yearly_rollup",
    "activityType": "SynapseNotebook",
    "activityRunEnd": "2026-08-02T11:04:03Z",
    "error": {
        "errorCode": "PYTHON_KEY_ERROR",
        "message": "KeyError: 'DDS_AL_YR'",
        "failureType": "UserError",
    },
    "input": {"sparkPool": "pool1", "notebook": "al_yearly_rollup"},
}
LOG = (
    "Cell 2:\n"
    "  File \"al_yearly_rollup.py\", line 14, in <module>\n"
    "    yearly = df.groupBy(df['DDS_AL_YR']).agg(...)\n"
    "KeyError: 'DDS_AL_YR'\n"
)

ROLLUP_CELLS = [
    CodeRef(
        path="notebooks/al_yearly_rollup.py",
        locator="cell 1",
        content=(
            "# activity: yearly_rollup, cell 1\n"
            "from pyspark.sql.functions import count\n"
            "df = spark.table('silver.dds_al')\n"
            "# columns: DDS_AL_YY, DDS_AL_MM, DDS_AL_DD, DDS_AL_NEWFLD, DDS_AL_OLDFLD\n"
        ),
        source="git_notebook",
    ),
    CodeRef(
        path="notebooks/al_yearly_rollup.py",
        locator="cell 2",
        content=(
            "# activity: yearly_rollup, cell 2\n"
            "yearly = df.groupBy(df['DDS_AL_YR']).agg(count('*').alias('n'))\n"
            "yearly.write.format('delta').mode('overwrite').saveAsTable('gold.al_yearly')\n"
        ),
        source="git_notebook",
    ),
]


class _StubRepo:
    def pipeline(self, name):
        return None

    def activity(self, pipeline_name, activity_name):
        return None

    def notebook_cells(self, name):
        if name == "al_yearly_rollup":
            return ROLLUP_CELLS
        return []


def build_envelope():
    with patch("src.ingest.synapse_client.msal.ConfidentialClientApplication"):
        client = SynapseClient(_settings())
    with patch.object(SynapseClient, "failed_pipeline_runs", return_value=[RUN]), \
         patch.object(SynapseClient, "failed_activities", return_value=[ACTIVITY]), \
         patch.object(SynapseClient, "spark_trace", return_value=LOG):
        envelopes = client.collect(
            since=datetime(2026, 8, 2, tzinfo=UTC),
            until=datetime(2026, 8, 2, 12, tzinfo=UTC),
        )
    return envelopes[0]


class _StubStore:
    def similar_resolved(self, pipeline, category, limit=3):
        return []


def main() -> None:
    load_dotenv()
    settings = _settings()
    # Demo-only: give the critic loop more feedback rounds than the production
    # default (2) so a single run is likelier to converge on a verified fix
    # for this walkthrough, instead of external retries that start from a
    # fresh, uninformed diagnosis each time.
    settings.max_critic_retries = 4
    env = build_envelope()
    store = IncidentStore(settings.postgres_dsn)
    email = EmailWriter(settings)

    is_new, existing = store.record_occurrence(env)
    if not is_new:
        print(f"known fault {env.fingerprint} — {existing['occurrences']} occurrence(s) on file")
        print(f"DELETE FROM incident WHERE fingerprint = '{env.fingerprint}';")
        return

    print(f"new fault recorded: {env.fingerprint}")

    reasoner = OpenAIReasoner(settings, model="gpt-4o")
    graph = agent_graph.build(settings, _StubRepo(), store, mdfe=None, reasoner=reasoner)
    result = graph.invoke({"envelope": env})

    diagnosis = result["diagnosis"]
    suggestion = result.get("suggestion")
    store.save_analysis(env.fingerprint, diagnosis, suggestion)

    print(f"saved to Postgres: category={diagnosis.category} severity={diagnosis.severity} "
          f"verified={suggestion.verified if suggestion else False}")

    if email.enabled:
        email.send_suggestion(env, diagnosis, suggestion, occurrences=1)
        print(f"emailed {settings.email_to}")

    print("\nView it: http://localhost:8080/incidents")


if __name__ == "__main__":
    main()
