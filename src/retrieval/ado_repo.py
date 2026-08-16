"""
Codebase retrieval from Azure DevOps Repos.

The important design decision: structural lookup runs before vector search, and
usually makes it unnecessary.

A failure names its pipeline and activity. A Git-backed Synapse workspace stores
that pipeline at a known path. So the mapping from error to source is
deterministic — no embedding required, no chance of retrieving the wrong file.

Vector search is then used only for *surrounding* context: what upstream
activity produced this dataset, which other notebooks touch the same table,
what a similar past incident looked like. That is a genuine similarity problem.
Using embeddings for the primary lookup, when an exact answer exists, is how
these systems end up reasoning confidently about the wrong file.
"""

from __future__ import annotations

import base64
import json
import logging

from src.config import Settings
from src.core.guard import repo_session
from src.core.redact import redact_code
from src.models import CodeRef

log = logging.getLogger(__name__)


class RepoReader:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.http = repo_session()
        token = base64.b64encode(f":{settings.ado_read_pat}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}"}

    def _item(self, path: str) -> str | None:
        url = (
            f"{self.s.ado_base}/_apis/git/repositories/{self.s.ado_repo_id}/items"
            f"?path={path}&includeContent=true&api-version=7.1"
            f"&versionDescriptor.version={self.s.ado_branch}"
            f"&versionDescriptor.versionType=branch"
        )
        resp = self.http.get(url, headers=self.headers)
        if resp.status_code == 404:
            log.warning("artifact not found in repo: %s", path)
            return None
        resp.raise_for_status()
        try:
            return resp.json().get("content")
        except Exception:
            return resp.text

    # ---------------- exact lookups ----------------

    def pipeline(self, name: str) -> CodeRef | None:
        content = self._item(f"/pipeline/{name}.json")
        if not content:
            return None
        return CodeRef(path=f"/pipeline/{name}.json", content=redact_code(content))

    def activity(self, pipeline_name: str, activity_name: str) -> CodeRef | None:
        """Just the failing activity node, not the whole pipeline.

        A large pipeline JSON is mostly irrelevant to one broken Copy activity,
        and feeding all of it dilutes the diagnosis.
        """
        ref = self.pipeline(pipeline_name)
        if not ref:
            return None
        try:
            doc = json.loads(ref.content)
        except json.JSONDecodeError:
            return ref

        activities = (doc.get("properties") or {}).get("activities", [])
        for node in _walk_activities(activities):
            if node.get("name") == activity_name:
                return CodeRef(
                    path=ref.path,
                    locator=f'activity "{activity_name}"',
                    content=json.dumps(node, indent=2),
                )
        return ref

    def notebook_cells(self, name: str) -> list[CodeRef]:
        """Notebook JSON unpacked to one CodeRef per cell.

        Cell-level granularity matters: a traceback points at a line number, and
        the critic needs to check proposed identifiers against the cell that
        actually failed rather than the whole notebook.
        """
        content = self._item(f"/notebook/{name}.json")
        if not content:
            return []
        try:
            doc = json.loads(content)
        except json.JSONDecodeError:
            return [CodeRef(path=f"/notebook/{name}.json", content=redact_code(content))]

        cells = (doc.get("properties") or {}).get("cells", [])
        refs: list[CodeRef] = []
        for index, cell in enumerate(cells):
            source = cell.get("source")
            text = "".join(source) if isinstance(source, list) else str(source or "")
            if not text.strip():
                continue
            refs.append(
                CodeRef(
                    path=f"/notebook/{name}.json",
                    locator=f"cell {index}",
                    content=redact_code(text),
                )
            )
        return refs

    def sql_script(self, name: str) -> CodeRef | None:
        content = self._item(f"/sqlscript/{name}.json")
        if not content:
            return None
        try:
            doc = json.loads(content)
            query = (doc.get("properties") or {}).get("content", {}).get("query", content)
        except json.JSONDecodeError:
            query = content
        return CodeRef(path=f"/sqlscript/{name}.json", content=redact_code(query))

    def dataset(self, name: str) -> CodeRef | None:
        content = self._item(f"/dataset/{name}.json")
        if not content:
            return None
        return CodeRef(path=f"/dataset/{name}.json", content=redact_code(content))


def _walk_activities(activities: list[dict]):
    """Yield every activity, descending into ForEach, If and Until containers."""
    for act in activities or []:
        yield act
        props = act.get("typeProperties") or {}
        for key in ("activities", "ifTrueActivities", "ifFalseActivities", "defaultActivities"):
            nested = props.get(key)
            if nested:
                yield from _walk_activities(nested)
        for case in props.get("cases") or []:
            yield from _walk_activities(case.get("activities", []))
