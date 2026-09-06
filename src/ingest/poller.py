"""The main loop: poll, gate, analyse, file."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from src.agent import graph as agent_graph
from src.agent.nodes import Reasoner
from src.config import Settings
from src.core.store import IncidentStore
from src.emit.ado_boards import BoardsWriter
from src.emit.email import EmailWriter
from src.ingest.synapse_client import SynapseClient
from src.models import Category, Diagnosis, ErrorEnvelope, Severity, Suggestion
from src.retrieval.ado_repo import RepoReader
from src.retrieval.mdfe_metadata import MdfeMetadataReader

log = logging.getLogger(__name__)


class Sentinel:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.store = IncidentStore(settings.postgres_dsn)
        self.synapse = SynapseClient(settings)
        self.repo = RepoReader(settings)
        self.boards = BoardsWriter(settings)
        self.email = EmailWriter(settings)
        # Config-driven retrieval (MDFE) only turns on when a metadata DSN is
        # configured; on a fully code-driven workspace retrieve() falls back to
        # the Git-only path.
        self.mdfe = MdfeMetadataReader(settings.mdfe_dsn) if settings.mdfe_dsn else None

        critic_reasoner = None
        if settings.critic_aoai_deployment:
            critic_settings = settings.model_copy(update={"aoai_deployment": settings.critic_aoai_deployment})
            critic_reasoner = Reasoner(critic_settings)

        self.graph = agent_graph.build(
            settings, self.repo, self.store, self.mdfe, critic_reasoner=critic_reasoner
        )

    def run_once(self) -> dict[str, int]:
        now = datetime.now(UTC)
        cursor = self.store.get_cursor(default=now - timedelta(hours=1))
        since = cursor - timedelta(seconds=self.s.poll_overlap_seconds)

        envelopes = self.synapse.collect(since=since, until=now)
        stats = {"seen": len(envelopes), "analysed": 0, "cached": 0, "filed": 0}

        for env in envelopes:
            is_new, existing = self.store.record_occurrence(env)

            if is_new:
                self._analyse_and_file(env)
                stats["analysed"] += 1
                stats["filed"] += 1
            else:
                stats["cached"] += 1
                self._handle_known(env, existing)

        self.store.set_cursor(now)
        log.info("cycle complete: %s", stats)
        return stats

    # ---------------- new fault ----------------

    def _analyse_and_file(self, env: ErrorEnvelope) -> None:
        final = self.graph.invoke({"envelope": env})

        diagnosis: Diagnosis = final.get("diagnosis") or Diagnosis(
            category=Category.UNKNOWN,
            severity=Severity.MEDIUM,
            root_cause="Analysis did not complete.",
        )
        suggestion: Suggestion | None = final.get("suggestion")

        self.store.save_analysis(env.fingerprint, diagnosis, suggestion)
        work_item_id = self.boards.create_bug(env, diagnosis, suggestion, occurrences=1)
        self.store.link_work_item(env.fingerprint, work_item_id)
        self.email.send_suggestion(env, diagnosis, suggestion, occurrences=1)

    # ---------------- known fault ----------------

    def _handle_known(self, env: ErrorEnvelope, existing: dict | None) -> None:
        """No model call. Attach the occurrence, escalate if it keeps happening.

        Escalation is the point at which a recurring known fault stops being
        noise and becomes a signal that the cached fix was never applied.
        """
        if not existing:
            return

        work_item_id = existing.get("work_item_id")
        occurrences = (existing.get("occurrences") or 0) + 1

        if work_item_id:
            self.boards.add_occurrence_comment(work_item_id, env, occurrences)
        else:
            diagnosis = Diagnosis(
                category=Category(existing.get("category") or "unknown"),
                severity=Severity(existing.get("severity") or "medium"),
                root_cause=existing.get("root_cause") or "",
                confidence=existing.get("confidence") or 0.0,
            )
            suggestion = None
            if existing.get("suggestion_diff"):
                suggestion = Suggestion(
                    summary=existing.get("suggestion_summary") or "",
                    diff=existing.get("suggestion_diff") or "",
                    rationale="",
                    expected_improvement=existing.get("expected_improvement") or "",
                    verified=bool(existing.get("verified")),
                )
            new_id = self.boards.create_bug(env, diagnosis, suggestion, occurrences)
            self.store.link_work_item(env.fingerprint, new_id)

        if occurrences == self.s.escalate_after_occurrences:
            log.warning(
                "fault %s has recurred %d times — the proposed fix was not applied",
                env.fingerprint,
                occurrences,
            )
