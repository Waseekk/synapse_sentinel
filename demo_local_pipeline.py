"""
Local, no-Azure pipeline run: the same 2026-08-01 MDFE incident replayed
through retrieve -> classify -> diagnose -> suggest -> critic, but this time
writing the result to a real Postgres `incident` row (via IncidentStore, the
same class Sentinel.run_once() uses) and emailing the suggestion, instead of
bypassing both with in-memory stubs the way demo_github_models.py does.

What's still stubbed, and why:
  - Synapse/ADO/MDFE-Postgres: no live workspace to poll, same synthetic
    fixture content as demo_github_models.py.
  - ADO Boards ticket filing: needs a real Azure DevOps org — skipped here,
    printed instead of created.
What's real:
  - The Postgres `incident` row (dedup gate, saved diagnosis + suggestion) —
    browsable at /incidents once `uvicorn src.main:app` is running against
    the same database.
  - The email, if SMTP_USER / SMTP_APP_PASSWORD / EMAIL_TO are set in .env.

Setup:
    docker compose up -d postgres
    python demo_local_pipeline.py
"""

from __future__ import annotations

import os

from dotenv import load_dotenv
from openai import OpenAI

from src.agent import graph as agent_graph
from src.agent.nodes import Reasoner
from src.config import Settings
from src.core.store import IncidentStore
from src.emit.email import EmailWriter

from demo_github_models import _StubMdfe, _StubRepo, _settings, build_envelope


class OpenAIReasoner(Reasoner):
    def __init__(self, settings: Settings, model: str) -> None:
        self.s = settings
        self.s.aoai_deployment = model
        self.client = OpenAI(api_key=os.environ["OPENAI_API_KEY"])


def main() -> None:
    load_dotenv()
    settings = _settings()
    env = build_envelope()
    store = IncidentStore(settings.postgres_dsn)
    email = EmailWriter(settings)

    is_new, existing = store.record_occurrence(env)
    if not is_new:
        print(f"known fault {env.fingerprint} — {existing['occurrences']} occurrence(s) on file")
        print("Delete the row (or change the fixture) to see a fresh run: "
              f"DELETE FROM incident WHERE fingerprint = '{env.fingerprint}';")
        return

    print(f"new fault recorded: {env.fingerprint}")

    reasoner = OpenAIReasoner(settings, model="gpt-4o")
    graph = agent_graph.build(settings, _StubRepo(), store, _StubMdfe(), reasoner=reasoner)
    result = graph.invoke({"envelope": env})

    diagnosis = result["diagnosis"]
    suggestion = result.get("suggestion")
    store.save_analysis(env.fingerprint, diagnosis, suggestion)

    print(f"saved to Postgres: category={diagnosis.category} severity={diagnosis.severity} "
          f"verified={suggestion.verified if suggestion else False}")

    if email.enabled:
        email.send_suggestion(env, diagnosis, suggestion, occurrences=1)
        print(f"emailed {settings.email_to}")
    else:
        print("SMTP not configured (SMTP_USER/SMTP_APP_PASSWORD/EMAIL_TO) — email skipped")

    print("no ADO org configured — ticket filing skipped (would call BoardsWriter.create_bug)")
    print("\nView it: http://localhost:8080/incidents")


if __name__ == "__main__":
    main()
