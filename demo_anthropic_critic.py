"""
Two-model demo: the same 2026-08-01 MDFE incident (LLDALPMFBD_CDZ1), but the
critic is no longer the same model grading its own suggestion.

  suggest -> OpenAI (gpt-4o), same client as demo_local_pipeline.py
  critic  -> Anthropic Claude, a genuinely independent second opinion

(OpenAI was the original plan here, matching demo_github_models.py,
but it's mid-retirement brownout as of 2026-09 and returning 410s — OpenAI
direct is the stand-in suggester.)

Why this matters more than it sounds: the deterministic half of the critic
(nodes.py:critic — every identifier the model claims to use must appear
literally in the retrieved code) is a real independent check because it's
code, not a model. The adversarial *model* pass historically was not — same
weights, same blind spots, reviewing its own output. Splitting the vendor
for that second pass means a systematic mistake in one provider's model
doesn't get to rubber-stamp itself.

src/agent/graph.py:build() takes an optional critic_reasoner for exactly
this; it defaults to the main reasoner (single-model, current prod
behaviour) when not supplied.

Setup:
    export OPENAI_API_KEY=<your OpenAI key>       # suggester
    export ANTHROPIC_API_KEY=<your Anthropic key>  # critic
    python demo_anthropic_critic.py

Optional env vars:
    OPENAI_MODEL      default "gpt-4o"
    ANTHROPIC_MODEL   default "claude-sonnet-5"
"""

from __future__ import annotations

import json
import os
import re
from typing import Any

from anthropic import Anthropic
from dotenv import load_dotenv

from src.agent import graph as agent_graph
from src.agent.nodes import Reasoner
from src.config import Settings

from demo_github_models import _StubMdfe, _StubRepo, _settings, build_envelope
from demo_local_pipeline import OpenAIReasoner


class AnthropicReasoner(Reasoner):
    """Same _json_call contract as Reasoner, pointed at Claude instead of an
    OpenAI-compatible endpoint — Claude has no `response_format=json_object`,
    so the instruction to emit bare JSON goes in the system prompt instead."""

    def __init__(self, settings: Settings, model: str) -> None:
        self.s = settings
        self.s.aoai_deployment = model
        headers = {}
        workspace_id = os.environ.get("ANTHROPIC_WORKSPACE_ID")
        if workspace_id:
            headers["anthropic-workspace-id"] = workspace_id
        self.client = Anthropic(api_key=os.environ["ANTHROPIC_API_KEY"], default_headers=headers)

    def _json_call(self, system: str, user: str, temperature: float = 0.1) -> dict[str, Any]:
        # temperature is intentionally not forwarded — claude-sonnet-5 rejects
        # it outright ("temperature is deprecated for this model").
        resp = self.client.messages.create(
            model=self.s.aoai_deployment,
            max_tokens=2048,
            system=system + "\n\nRespond with ONLY a single valid JSON object. No markdown fences, no prose.",
            messages=[{"role": "user", "content": user}],
        )
        raw = "".join(block.text for block in resp.content if block.type == "text")
        cleaned = re.sub(r"^```(?:json)?|```$", "", raw.strip(), flags=re.MULTILINE).strip()
        try:
            return json.loads(cleaned)
        except json.JSONDecodeError:
            print(f"critic model returned unparseable JSON: {cleaned[:400]}")
            return {}


class _StubStore:
    """No Postgres in this demo — no prior-accepted-fix corpus to draw on."""

    def similar_resolved(self, pipeline, category, limit=3):
        return []


def main() -> None:
    load_dotenv()
    if not os.environ.get("OPENAI_API_KEY"):
        raise SystemExit("set OPENAI_API_KEY in .env first (suggester)")
    if not os.environ.get("ANTHROPIC_API_KEY"):
        raise SystemExit("set ANTHROPIC_API_KEY in .env first (critic)")

    settings = _settings()
    env = build_envelope()

    print(f"Incident:       {env.pipeline_name} / {env.activity_name}")
    print(f"Fingerprint:    {env.fingerprint}")
    print()

    suggester = OpenAIReasoner(
        settings, model=os.environ.get("OPENAI_MODEL") or "gpt-4o"
    )
    # A separate Settings instance, not the same object as `settings` above —
    # both reasoners stash their model name on `self.s.aoai_deployment`, and
    # sharing one object would make the second constructor clobber the first.
    critic_reasoner = AnthropicReasoner(
        Settings(**settings.model_dump()),
        model=os.environ.get("ANTHROPIC_MODEL") or "claude-sonnet-5",
    )

    graph = agent_graph.build(
        settings, _StubRepo(), _StubStore(), _StubMdfe(),
        reasoner=suggester, critic_reasoner=critic_reasoner,
    )
    result = graph.invoke({"envelope": env})

    diagnosis = result["diagnosis"]
    suggestion = result.get("suggestion")

    print("== Diagnosis (OpenAI) ==")
    print(f"category: {diagnosis.category}  severity: {diagnosis.severity}  confidence: {diagnosis.confidence}")
    print(diagnosis.root_cause)
    print()

    if suggestion:
        print("== Suggestion (OpenAI) ==")
        print(suggestion.summary)
        print()
        print("== Verification (Claude — independent model) ==")
        print(f"verified: {suggestion.verified}")
        if suggestion.critic_notes:
            print(f"notes: {suggestion.critic_notes}")
        print()
        print(suggestion.diff or "(no diff — critic did not verify a fix)")


if __name__ == "__main__":
    main()
