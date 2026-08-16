"""Incident persistence and the dedup gate."""

from __future__ import annotations

import logging
from datetime import UTC, datetime

import psycopg
from psycopg.rows import dict_row

from src.models import Diagnosis, ErrorEnvelope, Suggestion

log = logging.getLogger(__name__)


class IncidentStore:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    def _conn(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn, row_factory=dict_row, autocommit=True)

    # ---------------- cursor ----------------

    def get_cursor(self, default: datetime) -> datetime:
        with self._conn() as conn:
            row = conn.execute("SELECT last_polled FROM poll_cursor WHERE id = 1").fetchone()
            return row["last_polled"] if row else default

    def set_cursor(self, ts: datetime) -> None:
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO poll_cursor (id, last_polled) VALUES (1, %s)
                ON CONFLICT (id) DO UPDATE SET last_polled = EXCLUDED.last_polled
                """,
                (ts,),
            )

    # ---------------- the dedup gate ----------------

    def record_occurrence(self, env: ErrorEnvelope) -> tuple[bool, dict | None]:
        """Log this failure and report whether the fault is already known.

        Returns ``(is_new_fault, existing_incident)``.

        A False here is the single largest cost lever in the system: it skips
        retrieval, the model call and the critic, and reuses a resolution that
        an engineer has already reviewed once.
        """
        now = datetime.now(UTC)
        with self._conn() as conn:
            existing = conn.execute(
                "SELECT * FROM incident WHERE fingerprint = %s", (env.fingerprint,)
            ).fetchone()

            if existing is None:
                conn.execute(
                    """
                    INSERT INTO incident (
                        fingerprint, pipeline_name, activity_name, activity_type,
                        notebook_name, error_code, sample_message,
                        occurrences, first_seen, last_seen
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,1,%s,%s)
                    ON CONFLICT (fingerprint) DO NOTHING
                    """,
                    (
                        env.fingerprint, env.pipeline_name, env.activity_name,
                        env.activity_type, env.notebook_name, env.error_code,
                        env.error_message[:8000], env.failed_at, env.failed_at,
                    ),
                )
            else:
                conn.execute(
                    """
                    UPDATE incident
                       SET occurrences = occurrences + 1,
                           last_seen   = GREATEST(last_seen, %s)
                     WHERE fingerprint = %s
                    """,
                    (env.failed_at, env.fingerprint),
                )

            inserted = conn.execute(
                """
                INSERT INTO occurrence (fingerprint, run_id, activity_run_id, failed_at)
                VALUES (%s,%s,%s,%s)
                ON CONFLICT (run_id, activity_run_id) DO NOTHING
                RETURNING id
                """,
                (env.fingerprint, env.run_id, env.activity_run_id, env.failed_at),
            ).fetchone()

            if inserted is None:
                log.debug("occurrence %s already recorded", env.activity_run_id)

        if existing is None:
            log.info("new fault %s in %s", env.fingerprint, env.pipeline_name)
            return True, None

        log.info(
            "known fault %s — occurrence %d, serving cached analysis",
            env.fingerprint,
            (existing.get("occurrences") or 0) + 1,
        )
        return False, dict(existing)

    # ---------------- analysis ----------------

    def save_analysis(
        self,
        fingerprint: str,
        diagnosis: Diagnosis,
        suggestion: Suggestion | None,
    ) -> None:
        with self._conn() as conn:
            conn.execute(
                """
                UPDATE incident
                   SET category = %s, severity = %s, root_cause = %s, confidence = %s,
                       suggestion_summary = %s, suggestion_diff = %s,
                       expected_improvement = %s, verified = %s
                 WHERE fingerprint = %s
                """,
                (
                    diagnosis.category, diagnosis.severity, diagnosis.root_cause,
                    diagnosis.confidence,
                    suggestion.summary if suggestion else None,
                    suggestion.diff if suggestion else None,
                    suggestion.expected_improvement if suggestion else None,
                    suggestion.verified if suggestion else False,
                    fingerprint,
                ),
            )

    def link_work_item(self, fingerprint: str, work_item_id: int) -> None:
        with self._conn() as conn:
            conn.execute(
                "UPDATE incident SET work_item_id = %s WHERE fingerprint = %s",
                (work_item_id, fingerprint),
            )

    def similar_resolved(self, pipeline: str, category: str | None, limit: int = 3) -> list[dict]:
        """Past accepted fixes — the corpus that makes the agent improve over time."""
        with self._conn() as conn:
            return conn.execute(
                """
                SELECT fingerprint, sample_message, root_cause, suggestion_summary
                  FROM incident
                 WHERE outcome = 'accepted'
                   AND (pipeline_name = %s OR category = %s)
                 ORDER BY last_seen DESC
                 LIMIT %s
                """,
                (pipeline, category, limit),
            ).fetchall()
