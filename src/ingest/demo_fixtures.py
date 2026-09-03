"""Synthetic faults for the live demo poller (src/ingest/demo_poller.py).

Lives in src/, unlike the root-level demo_*.py scripts, because it has to ship
inside the Docker image to be importable at container runtime — the Dockerfile
only COPYs src/ and sql/. Mirrors the fixtures in demo_github_models.py and
demo_code_defect.py; kept separate rather than imported from them since those
aren't part of the image.
"""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import patch

from src.config import Settings
from src.ingest.synapse_client import SynapseClient
from src.models import CodeRef, ErrorEnvelope

VARCHAR_RUN = {"runId": "live-run-1", "pipelineName": "LLDALPMFBD_CDZ1", "runEnd": None}
VARCHAR_ACTIVITY = {
    "activityRunId": "live-act-1",
    "activityName": "delta_sink",
    "activityType": "SynapseNotebook",
    "activityRunEnd": None,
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
VARCHAR_LOG = (
    "2026-08-01 09:17:32.584 [ INFO ]: Starting MDFE-Processor....\n"
    "2026-08-01 09:17:38.611 [ INFO ]: extraParams => mappingId=LLDALPMFBD_CDZ1\n"
    "2026-08-01 09:17:38.612 [ INFO ]: Setting System Property - mappingId ->LLDALPMFBD_CDZ1\n"
    "2026-08-01 09:17:38.616 [ INFO ]: Read config Json for App Id :: bdp_agent_bd_dataplatform_general\n"
    "2026-08-01 09:18:13.512 [ INFO ]: Filtering Mappings based on input Mapping Ids :: LLDALPMFBD_CDZ1\n"
    "2026-08-01 09:18:13.729 [ INFO ]: Executing mapping id :: LLDALPMFBD_CDZ1\n"
    "2026-08-01 09:29:47.902 [ INFO ]: Transformation-RulesQuery:: SELECT DDS_AL_CO AS DDS_AL_CO,"
    "DDS_AL_POLNUM AS DDS_AL_POLNUM,DDS_AL_YY AS DDS_AL_YY,DDS_AL_NEWFLD AS DDS_AL_NEWFLD,"
    "DDS_AL_OLDFLD AS DDS_AL_OLDFLD FROM SOR_DQ_DF_TABLE\n"
    "2026-08-01 09:29:48.422 [ INFO ]: Do TRUNCATE + APPEND\n"
    "2026-08-01 09:37:27.326 [ ERROR ]: [DELTA_EXCEED_CHAR_VARCHAR_LIMIT] Exceeds char/varchar "
    "type length limitation. Failed check: (isnull('DDS_AL_NEWFLD') OR (length('DDS_AL_NEWFLD') <= 50)).\n"
)

MDFE_CONFIG = CodeRef(
    path="MDFECONFIGS[bdp_agent_bd_dataplatform_general]",
    locator="mapping LLDALPMFBD_CDZ1",
    content=(
        '{"mappingId": "LLDALPMFBD_CDZ1", "sinkMode": "TRUNCATE_APPEND", '
        '"sourceFormat": "csv", "targetTable": "silver.dds_al"}'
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

ROLLUP_RUN = {"runId": "live-run-2", "pipelineName": "AL_YEARLY_ROLLUP", "runEnd": None}
ROLLUP_ACTIVITY = {
    "activityRunId": "live-act-2",
    "activityName": "yearly_rollup",
    "activityType": "SynapseNotebook",
    "activityRunEnd": None,
    "error": {
        "errorCode": "PYTHON_KEY_ERROR",
        "message": "KeyError: 'DDS_AL_YR'",
        "failureType": "UserError",
    },
    "input": {"sparkPool": "pool1", "notebook": "al_yearly_rollup"},
}
ROLLUP_LOG = (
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


class DemoRepo:
    def pipeline(self, name):
        return None

    def activity(self, pipeline_name, activity_name):
        if activity_name == "delta_sink":
            return DELTA_SINK_CELL
        return None

    def notebook_cells(self, name):
        if name == "al_yearly_rollup":
            return ROLLUP_CELLS
        return []


class DemoMdfe:
    def mapping_config(self, app_id, mapping_id=None):
        return [MDFE_CONFIG]

    def target_table_for(self, app_id, mapping_id=None):
        return "silver.dds_al"

    def target_schema(self, table):
        return TARGET_SCHEMA


def _build(settings: Settings, run: dict, activity: dict, log_text: str, when: datetime) -> ErrorEnvelope:
    # A real Synapse tenant hands back a fresh runId/activityRunId on every
    # poll; these fixtures don't, so without suffixing them per call every
    # cycle after the first collides on the occurrence table's (run_id,
    # activity_run_id) uniqueness check and gets silently dropped — the
    # fingerprint's occurrence counter still climbs, but the per-run audit
    # trail in the `occurrence` table stops at 1 row.
    stamp = when.strftime("%Y%m%dT%H%M%S%f")
    run = {**run, "runId": f"{run['runId']}-{stamp}", "runEnd": when.isoformat().replace("+00:00", "Z")}
    activity = {
        **activity,
        "activityRunId": f"{activity['activityRunId']}-{stamp}",
        "activityRunEnd": when.isoformat().replace("+00:00", "Z"),
    }
    with patch("src.ingest.synapse_client.msal.ConfidentialClientApplication"):
        client = SynapseClient(settings)
    with patch.object(SynapseClient, "failed_pipeline_runs", return_value=[run]), \
         patch.object(SynapseClient, "failed_activities", return_value=[activity]), \
         patch.object(SynapseClient, "spark_trace", return_value=log_text):
        envelopes = client.collect(since=when, until=when)
    return envelopes[0]


def build_varchar_fault(settings: Settings, when: datetime | None = None) -> ErrorEnvelope:
    return _build(settings, VARCHAR_RUN, VARCHAR_ACTIVITY, VARCHAR_LOG, when or datetime.now(UTC))


def build_rollup_fault(settings: Settings, when: datetime | None = None) -> ErrorEnvelope:
    return _build(settings, ROLLUP_RUN, ROLLUP_ACTIVITY, ROLLUP_LOG, when or datetime.now(UTC))
