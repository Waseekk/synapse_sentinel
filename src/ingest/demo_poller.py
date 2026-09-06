"""Live-looking poller for environments with no real Synapse/ADO workspace.

main.py falls back to this when Sentinel() can't construct (MSAL tenant
discovery needs a real Azure tenant). Same run_once() -> scheduler.add_job
shape as Sentinel, so the FastAPI app polls on a real interval and the
dashboard fills in on its own — the only difference is where the "failures"
come from: a small rotating set of synthetic faults instead of a live API.

Cost stays bounded regardless of how long or how often this polls: a fault's
fingerprint is deterministic (see fingerprint.compute), so only the first
occurrence of each of the two fixtures ever reaches the LLM chain. Every
occurrence after that is the cheap known-fault path — a Postgres update, no
model calls. ADO ticket filing is skipped entirely (there's no real ADO org
to file into); email still fires for real if SMTP is configured.
"""

from __future__ import annotations

import itertools
import logging

from openai import OpenAI

from src.agent import graph as agent_graph
from src.agent.nodes import Reasoner
from src.config import Settings
from src.core.store import IncidentStore
from src.emit.ado_boards import BoardsWriter
from src.emit.email import EmailWriter
from src.ingest.demo_fixtures import DemoMdfe, DemoRepo, build_rollup_fault, build_varchar_fault
from src.models import Category, Diagnosis, ErrorEnvelope, Severity, Suggestion

log = logging.getLogger(__name__)


class _OpenAIReasoner(Reasoner):
    """Same _json_call contract as Reasoner, pointed at public OpenAI instead
    of the in-tenant Azure OpenAI deployment Reasoner assumes — there's no
    Azure tenant to deploy into here."""

    def __init__(self, settings: Settings, model: str = "gpt-4o") -> None:
        self.s = settings.model_copy(update={"aoai_deployment": model})
        self.client = OpenAI(api_key=settings.openai_api_key)


class DemoPoller:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.store = IncidentStore(settings.postgres_dsn)
        self.email = EmailWriter(settings)
        self.boards = BoardsWriter(settings) if settings.ado_boards_pat != "demo" else None
        self.repo = DemoRepo()
        self.mdfe = DemoMdfe()
        reasoner = _OpenAIReasoner(settings)
        critic_reasoner = _OpenAIReasoner(settings, model=settings.critic_model)
        self.graph = agent_graph.build(
            settings, self.repo, self.store, self.mdfe,
            reasoner=reasoner, critic_reasoner=critic_reasoner,
        )
        self._faults = itertools.cycle([build_varchar_fault, build_rollup_fault])

    def run_once(self) -> dict[str, int]:
        build = next(self._faults)
        env = build(self.s)
        is_new, existing = self.store.record_occurrence(env)
        stats = {"seen": 1, "analysed": 0, "cached": 0}

        if is_new:
            self._analyse(env)
            stats["analysed"] = 1
        else:
            stats["cached"] = 1

        log.info("demo cycle complete: %s (%s)", stats, env.fingerprint)
        return stats

    def _analyse(self, env: ErrorEnvelope) -> None:
        final = self.graph.invoke({"envelope": env})

        diagnosis: Diagnosis = final.get("diagnosis") or Diagnosis(
            category=Category.UNKNOWN,
            severity=Severity.MEDIUM,
            root_cause="Analysis did not complete.",
        )
        suggestion: Suggestion | None = final.get("suggestion")

        self.store.save_analysis(env.fingerprint, diagnosis, suggestion)
        self.email.send_suggestion(env, diagnosis, suggestion, occurrences=1)

        if self.boards:
            work_item_id = self.boards.create_bug(env, diagnosis, suggestion, occurrences=1)
            self.store.link_work_item(env.fingerprint, work_item_id)
            log.info("filed real ADO work item %s for %s", work_item_id, env.fingerprint)
        else:
            log.info(
                "no ADO org configured — ticket filing skipped for %s",
                env.fingerprint,
            )
