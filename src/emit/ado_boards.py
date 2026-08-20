"""
Work item creation.

The fingerprint is written as a tag, and every create is preceded by a WIQL
query on that tag. This is what makes dedup survive process restarts, database
restores and redeploys: the board itself becomes the source of truth for what
has already been filed, so state loss on our side cannot produce duplicates.
"""

from __future__ import annotations

import base64
import html
import logging

from src.config import Settings
from src.core.guard import boards_session
from src.models import Diagnosis, ErrorEnvelope, Suggestion

log = logging.getLogger(__name__)

SEVERITY_MAP = {
    "critical": "1 - Critical",
    "high": "2 - High",
    "medium": "3 - Medium",
    "low": "4 - Low",
}


class BoardsWriter:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.http = boards_session()
        token = base64.b64encode(f":{settings.ado_boards_pat}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}"}

    def find_by_fingerprint(self, fingerprint: str) -> int | None:
        url = f"{self.s.ado_base}/_apis/wit/wiql?api-version=7.1"
        query = {
            "query": (
                "SELECT [System.Id] FROM WorkItems "
                "WHERE [System.TeamProject] = @project "
                f"AND [System.Tags] CONTAINS 'fp:{fingerprint}' "
                "AND [System.State] <> 'Closed' "
                "ORDER BY [System.CreatedDate] DESC"
            )
        }
        resp = self.http.post(
            url, headers={**self.headers, "Content-Type": "application/json"}, json=query
        )
        resp.raise_for_status()
        items = resp.json().get("workItems", [])
        return items[0]["id"] if items else None

    def create_bug(
        self,
        env: ErrorEnvelope,
        diagnosis: Diagnosis,
        suggestion: Suggestion | None,
        occurrences: int,
    ) -> int:
        existing = self.find_by_fingerprint(env.fingerprint)
        if existing:
            log.info("work item %s already tracks %s", existing, env.fingerprint)
            self.add_occurrence_comment(existing, env, occurrences)
            return existing

        title = f"[{env.pipeline_name}] {env.activity_name or 'pipeline'} — {diagnosis.category}"
        patch = [
            {"op": "add", "path": "/fields/System.Title", "value": title[:255]},
            {"op": "add", "path": "/fields/System.Tags",
             "value": f"synapse-sentinel; fp:{env.fingerprint}; {diagnosis.category}"},
            {"op": "add", "path": "/fields/Microsoft.VSTS.Common.Severity",
             "value": SEVERITY_MAP.get(diagnosis.severity, "3 - Medium")},
            {"op": "add", "path": "/fields/Microsoft.VSTS.TCM.ReproSteps",
             "value": _render_body(env, diagnosis, suggestion, occurrences)},
        ]
        if self.s.ado_area_path:
            patch.append(
                {"op": "add", "path": "/fields/System.AreaPath", "value": self.s.ado_area_path}
            )

        url = f"{self.s.ado_base}/_apis/wit/workitems/$Bug?api-version=7.1"
        resp = self.http.post(
            url,
            headers={**self.headers, "Content-Type": "application/json-patch+json"},
            json=patch,
        )
        resp.raise_for_status()
        work_item_id = resp.json()["id"]
        log.info("filed work item %s for %s", work_item_id, env.fingerprint)
        return work_item_id

    def add_occurrence_comment(self, work_item_id: int, env: ErrorEnvelope, occurrences: int) -> None:
        url = (
            f"{self.s.ado_base}/_apis/wit/workItems/{work_item_id}/comments"
            f"?api-version=7.1-preview.3"
        )
        body = {
            "text": (
                f"Recurred — occurrence {occurrences}. "
                f"Run <code>{html.escape(env.run_id)}</code> at {env.failed_at:%Y-%m-%d %H:%M} UTC."
            )
        }
        self.http.post(
            url, headers={**self.headers, "Content-Type": "application/json"}, json=body
        )


def _render_body(
    env: ErrorEnvelope,
    diagnosis: Diagnosis,
    suggestion: Suggestion | None,
    occurrences: int,
) -> str:
    esc = html.escape
    parts = [
        "<h3>What failed</h3>",
        f"<p><b>Pipeline:</b> {esc(env.pipeline_name)}<br>",
        f"<b>Activity:</b> {esc(env.activity_name or '-')} ({esc(env.activity_type or '-')})<br>",
        f"<b>Error code:</b> {esc(env.error_code or '-')}<br>",
        f"<b>Occurrences:</b> {occurrences}<br>",
        f"<b>Fingerprint:</b> <code>{esc(env.fingerprint)}</code></p>",
        "<h3>Error text</h3>",
        f"<pre>{esc(env.error_message[:3000])}</pre>",
        "<h3>Root cause</h3>",
        f"<p>{esc(diagnosis.root_cause)}</p>",
    ]

    if diagnosis.evidence:
        parts.append("<h3>Evidence</h3><ul>")
        parts += [f"<li>{esc(item)}</li>" for item in diagnosis.evidence]
        parts.append("</ul>")
        parts.append(f"<p><i>Confidence: {diagnosis.confidence:.2f}</i></p>")

    if suggestion and suggestion.diff:
        parts += [
            "<h3>Suggested change — not applied</h3>",
            f"<p>{esc(suggestion.summary)}</p>",
            f"<pre>{esc(suggestion.diff[:6000])}</pre>",
            f"<p><b>Why:</b> {esc(suggestion.rationale)}</p>",
            f"<p><b>Expected improvement:</b> {esc(suggestion.expected_improvement)}</p>",
            f"<p><i>Review status: {'verified against source' if suggestion.verified else 'UNVERIFIED'}</i></p>",
        ]
        if not suggestion.verified and suggestion.critic_notes:
            parts.append(
                f"<p><b>Unresolved review feedback:</b> {esc(suggestion.critic_notes)} "
                "— check this before applying anything.</p>"
            )
    else:
        parts += [
            "<h3>No verified fix</h3>",
            f"<p>{esc(suggestion.summary if suggestion else 'Analysis produced no proposal that survived review.')}</p>",
        ]

    parts.append(
        "<hr><p><i>Raised by Synapse Sentinel. This agent holds read-only access "
        "and has not modified any code. Any change requires a pull request opened "
        "by an engineer.</i></p>"
    )
    return "".join(parts)
