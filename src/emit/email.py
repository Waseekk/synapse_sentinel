"""Email notification for a filed incident.

Reuses ado_boards._render_body so the email and the work item say the same
thing — one incident, one narrative, two delivery channels.
"""

from __future__ import annotations

import logging
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from src.config import Settings
from src.emit.ado_boards import _render_body
from src.models import Diagnosis, ErrorEnvelope, Suggestion

log = logging.getLogger(__name__)


class EmailWriter:
    def __init__(self, settings: Settings) -> None:
        self.s = settings

    @property
    def enabled(self) -> bool:
        return bool(self.s.smtp_user and self.s.smtp_app_password and self.s.email_to)

    @property
    def _recipients(self) -> list[str]:
        return [addr.strip() for addr in (self.s.email_to or "").split(",") if addr.strip()]

    def send_suggestion(
        self,
        env: ErrorEnvelope,
        diagnosis: Diagnosis,
        suggestion: Suggestion | None,
        occurrences: int,
    ) -> None:
        if not self.enabled:
            log.info("SMTP not configured — skipping email for %s", env.fingerprint)
            return

        recipients = self._recipients
        msg = MIMEMultipart("alternative")
        msg["Subject"] = f"[Synapse Sentinel] {env.pipeline_name} — {diagnosis.category}"
        msg["From"] = self.s.smtp_user
        msg["To"] = ", ".join(recipients)
        msg.attach(MIMEText(_render_body(env, diagnosis, suggestion, occurrences), "html"))

        with smtplib.SMTP("smtp.gmail.com", 587) as server:
            server.starttls()
            server.login(self.s.smtp_user, self.s.smtp_app_password)
            server.sendmail(self.s.smtp_user, recipients, msg.as_string())

        log.info("emailed suggestion for %s to %s", env.fingerprint, recipients)
