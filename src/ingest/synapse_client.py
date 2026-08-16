"""
Synapse run-history client.

Two calls carry the work:

  POST /queryPipelineRuns                       -> which runs failed
  POST /pipelineruns/{runId}/queryActivityruns  -> why they failed

The pipeline-level record is too thin to reason from. It tells you the run
failed and gives a message that is usually a wrapper around the real one. The
activity records hold errorCode, failureType and the actual message, so the
second call is not optional.

For notebook activities even that is a wrapper: the Python traceback lives in
the Spark application, which is a third hop.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import msal

from src.config import Settings
from src.core import fingerprint, log_context
from src.core.guard import synapse_session
from src.core.redact import redact
from src.models import ErrorEnvelope

log = logging.getLogger(__name__)

SCOPE = ["https://dev.azuresynapse.net/.default"]


class SynapseClient:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.http = synapse_session(settings.synapse_host)
        self._msal = msal.ConfidentialClientApplication(
            client_id=settings.azure_client_id,
            client_credential=settings.azure_client_secret,
            authority=f"https://login.microsoftonline.com/{settings.azure_tenant_id}",
        )
        self._token: str | None = None
        self._token_expiry = datetime.now(UTC)

    # ---------------- auth ----------------

    def _headers(self) -> dict[str, str]:
        if self._token is None or datetime.now(UTC) >= self._token_expiry:
            result = self._msal.acquire_token_for_client(scopes=SCOPE)
            if "access_token" not in result:
                raise RuntimeError(
                    f"token acquisition failed: {result.get('error_description', result)}"
                )
            self._token = result["access_token"]
            self._token_expiry = datetime.now(UTC) + timedelta(
                seconds=int(result.get("expires_in", 3600)) - 300
            )
        return {"Authorization": f"Bearer {self._token}", "Content-Type": "application/json"}

    # ---------------- run history ----------------

    def failed_pipeline_runs(self, since: datetime, until: datetime) -> list[dict]:
        """Every failed run in the window, following continuation tokens."""
        url = f"{self.s.synapse_base}/queryPipelineRuns?api-version={self.s.synapse_api_version}"
        runs: list[dict] = []
        continuation: str | None = None

        while True:
            body = {
                "lastUpdatedAfter": since.isoformat(),
                "lastUpdatedBefore": until.isoformat(),
                "filters": [{"operand": "Status", "operator": "Equals", "values": ["Failed"]}],
                "orderBy": [{"orderBy": "RunEnd", "order": "ASC"}],
            }
            if continuation:
                body["continuationToken"] = continuation

            resp = self.http.post(url, headers=self._headers(), json=body)
            resp.raise_for_status()
            payload = resp.json()

            runs.extend(payload.get("value", []))
            continuation = payload.get("continuationToken")
            if not continuation:
                break

        log.info("found %d failed runs between %s and %s", len(runs), since, until)
        return runs

    def failed_activities(self, run_id: str, since: datetime, until: datetime) -> list[dict]:
        """Failed activity records for one run — where the real error text lives."""
        url = (
            f"{self.s.synapse_base}/pipelineruns/{run_id}/queryActivityruns"
            f"?api-version={self.s.synapse_api_version}"
        )
        body = {
            "lastUpdatedAfter": (since - timedelta(hours=24)).isoformat(),
            "lastUpdatedBefore": until.isoformat(),
            "filters": [{"operand": "Status", "operator": "Equals", "values": ["Failed"]}],
        }
        resp = self.http.post(url, headers=self._headers(), json=body)
        resp.raise_for_status()
        return resp.json().get("value", [])

    def spark_trace(self, livy_id: str | int, pool: str) -> str | None:
        """Second hop for notebook activities.

        The activity error for a failed notebook says the notebook failed. The
        Python traceback that says *why* is in the Spark application, and
        without it the fingerprint cannot tell two different notebook faults
        apart.
        """
        url = (
            f"{self.s.synapse_base}/monitoring/workloadTypes/spark/applications/"
            f"{livy_id}/queryOptions?api-version={self.s.synapse_api_version}"
            f"&sparkPoolName={pool}"
        )
        try:
            resp = self.http.get(url, headers=self._headers())
            resp.raise_for_status()
            data = resp.json()
            return data.get("errorInfo") or data.get("log") or None
        except Exception as exc:  # non-fatal: proceed with the wrapper message
            log.warning("spark trace unavailable for livy id %s: %s", livy_id, exc)
            return None

    # ---------------- envelope assembly ----------------

    def collect(self, since: datetime, until: datetime) -> list[ErrorEnvelope]:
        envelopes: list[ErrorEnvelope] = []

        for run in self.failed_pipeline_runs(since, until):
            run_id = run.get("runId")
            pipeline = run.get("pipelineName", "unknown")

            for act in self.failed_activities(run_id, since, until):
                error = act.get("error") or {}
                raw_message = error.get("message") or act.get("status", "")
                activity_type = act.get("activityType")

                trace = None
                if activity_type in {"SynapseNotebook", "ExecuteNotebook"}:
                    output = act.get("output") or {}
                    livy_id = output.get("livyId") or output.get("id")
                    pool = (act.get("input") or {}).get("sparkPool")
                    if livy_id and pool:
                        trace = self.spark_trace(livy_id, pool)

                # redact before anything else touches this text
                clean_message = redact(raw_message).text
                clean_trace = redact(trace).text if trace else None

                # Severity comes from what the job already did, not the error line
                # alone (see core/log_context.py). Extraction needs the raw driver
                # log — the redacted copy above has already lost the timestamps and
                # digit runs the signal patterns match on — so it runs against
                # `trace` before redaction. Nothing extracted here is persisted
                # verbatim: the rendered block is redacted below before it lands on
                # the envelope.
                ctx = log_context.extract(trace) if trace else None
                floor = log_context.severity_floor(ctx) if ctx else None

                envelope = ErrorEnvelope(
                    run_id=run_id,
                    activity_run_id=act.get("activityRunId"),
                    pipeline_name=pipeline,
                    activity_name=act.get("activityName"),
                    activity_type=activity_type,
                    notebook_name=(act.get("input") or {}).get("notebook"),
                    error_code=str(error.get("errorCode")) if error.get("errorCode") else None,
                    error_message=clean_message,
                    failure_type=error.get("failureType"),
                    failed_at=_parse_time(act.get("activityRunEnd") or run.get("runEnd")),
                    spark_trace=clean_trace,
                    log_context=redact(ctx.as_prompt_block()).text if ctx else None,
                    severity_floor=floor,
                    destructive_before_failure=ctx.destructive_before_failure if ctx else False,
                    mdfe_app_id=ctx.app_id if ctx else None,
                    mdfe_mapping_id=ctx.mapping_id if ctx else None,
                )
                envelope.fingerprint = fingerprint.compute(
                    pipeline_name=envelope.pipeline_name,
                    activity_name=envelope.activity_name,
                    error_code=envelope.error_code,
                    error_message=envelope.error_message,
                    spark_trace=envelope.spark_trace,
                )
                envelopes.append(envelope)

        return envelopes


def _parse_time(value: str | None) -> datetime:
    if not value:
        return datetime.now(UTC)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))
