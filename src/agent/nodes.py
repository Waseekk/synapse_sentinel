"""
Agent nodes.

Note what is absent: no node receives a write function. The agent cannot commit,
publish, trigger or cancel, because those capabilities were never handed to it.
That is the difference between a system that is forbidden to write and one that
is unable to.
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any, TypedDict

from openai import AzureOpenAI

from src.agent import prompts
from src.config import Settings
from src.models import Category, CodeRef, Diagnosis, ErrorEnvelope, Severity, Suggestion

log = logging.getLogger(__name__)


class AgentState(TypedDict, total=False):
    envelope: ErrorEnvelope
    code_refs: list[CodeRef]
    prior_fixes: list[dict]
    diagnosis: Diagnosis
    suggestion: Suggestion
    critic_attempts: int
    critic_feedback: str


class Reasoner:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.client = AzureOpenAI(
            azure_endpoint=settings.aoai_endpoint,
            api_key=settings.aoai_api_key,
            api_version=settings.aoai_api_version,
        )

    def _json_call(self, system: str, user: str, temperature: float = 0.1) -> dict[str, Any]:
        resp = self.client.chat.completions.create(
            model=self.s.aoai_deployment,
            temperature=temperature,
            response_format={"type": "json_object"},
            messages=[
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
        )
        raw = resp.choices[0].message.content or "{}"
        cleaned = re.sub(r"^```(?:json)?|```$", "", raw.strip(), flags=re.MULTILINE).strip()
        try:
            return json.loads(cleaned)
        except json.JSONDecodeError:
            log.error("model returned unparseable JSON: %s", cleaned[:400])
            return {}


# ---------------------------------------------------------------- context

def _render_context(state: AgentState, include_prior: bool = True) -> str:
    env = state["envelope"]
    blocks = [
        "## Failure",
        f"pipeline: {env.pipeline_name}",
        f"activity: {env.activity_name} ({env.activity_type})",
        f"error code: {env.error_code}",
        f"failure type: {env.failure_type}",
        "",
        "### Error message (redacted)",
        env.error_message[:4000],
    ]

    if env.spark_trace:
        blocks += ["", "### Spark traceback (redacted)", env.spark_trace[:4000]]

    # The preceding-events block goes above the code on purpose. It is what
    # determines blast radius, and a model that reads the code first tends to
    # anchor on the local defect and under-rate the incident.
    if env.log_context:
        blocks += ["", env.log_context]

    blocks += ["", "## Code and configuration"]
    for ref in state.get("code_refs", []):
        locator = f" :: {ref.locator}" if ref.locator else ""
        blocks += [f"### {ref.path}{locator}", "```", ref.content[:3500], "```", ""]

    if include_prior and state.get("prior_fixes"):
        blocks += ["## Previously accepted fixes on this pipeline"]
        for fix in state["prior_fixes"]:
            blocks.append(f"- {fix.get('root_cause')} -> {fix.get('suggestion_summary')}")

    return "\n".join(blocks)


# ---------------------------------------------------------------- nodes

def classify(state: AgentState, reasoner: Reasoner) -> AgentState:
    result = reasoner._json_call(prompts.CLASSIFY, _render_context(state, include_prior=False))
    try:
        category = Category(result.get("category", "unknown"))
    except ValueError:
        category = Category.UNKNOWN
    try:
        severity = Severity(result.get("severity", "medium"))
    except ValueError:
        severity = Severity.MEDIUM

    # The model reads the error text. The floor comes from what the job did.
    # A varchar overflow reads as medium until you notice the target was
    # truncated eight minutes earlier and is now empty - so the floor wins.
    floor = state["envelope"].severity_floor
    if floor:
        rank = {"low": 0, "medium": 1, "high": 2, "critical": 3}
        if rank.get(floor, 0) > rank.get(severity.value, 1):
            log.info(
                "raising severity %s -> %s: preceding events imply higher blast radius",
                severity.value, floor,
            )
            severity = Severity(floor)

    state["diagnosis"] = Diagnosis(
        category=category,
        severity=severity,
        root_cause=result.get("reasoning", ""),
    )
    log.info("classified %s as %s / %s", state["envelope"].fingerprint, category, severity)
    return state


def diagnose(state: AgentState, reasoner: Reasoner) -> AgentState:
    context = _render_context(state)
    if state.get("critic_feedback"):
        context += (
            "\n\n## A previous attempt was rejected in review\n"
            f"{state['critic_feedback']}\n"
            "Do not repeat it. If the code you were given cannot support a fix, say so."
        )

    result = reasoner._json_call(prompts.DIAGNOSE, context)
    existing = state.get("diagnosis")
    state["diagnosis"] = Diagnosis(
        category=existing.category if existing else Category.UNKNOWN,
        severity=existing.severity if existing else Severity.MEDIUM,
        root_cause=result.get("root_cause", "No root cause could be established."),
        evidence=result.get("evidence", []),
        confidence=float(result.get("confidence", 0.0)),
    )
    return state


def suggest(state: AgentState, reasoner: Reasoner) -> AgentState:
    diagnosis = state["diagnosis"]
    context = (
        _render_context(state)
        + f"\n\n## Diagnosis\n{diagnosis.root_cause}\n"
        + f"category: {diagnosis.category}\nevidence: {diagnosis.evidence}"
    )
    result = reasoner._json_call(prompts.SUGGEST, context, temperature=0.2)
    state["suggestion"] = Suggestion(
        summary=result.get("summary", ""),
        diff=result.get("diff", ""),
        rationale=result.get("rationale", ""),
        expected_improvement=result.get("expected_improvement", ""),
        identifiers_used=result.get("identifiers_used", []),
    )
    return state


def critic(state: AgentState, reasoner: Reasoner) -> AgentState:
    """Verification in two layers: deterministic, then model.

    The deterministic layer catches the failure that matters most and catches it
    for free. If the model proposed a column that does not exist anywhere in the
    retrieved code, no amount of further reasoning fixes that — reject and
    return.
    """
    suggestion = state["suggestion"]
    corpus = "\n".join(ref.content for ref in state.get("code_refs", []))

    missing = [
        identifier
        for identifier in suggestion.identifiers_used
        if identifier and identifier not in corpus
    ]

    if missing:
        suggestion.verified = False
        suggestion.critic_notes = (
            "Identifiers absent from the retrieved code: " + ", ".join(missing)
        )
        state["critic_feedback"] = suggestion.critic_notes
        state["critic_attempts"] = state.get("critic_attempts", 0) + 1
        log.warning("critic rejected %s: %s", state["envelope"].fingerprint, missing)
        return state

    context = (
        _render_context(state, include_prior=False)
        + f"\n\n## Proposed fix\n{json.dumps(suggestion.model_dump(), indent=2)}"
        + f"\n\n## Stated root cause\n{state['diagnosis'].root_cause}"
    )
    result = reasoner._json_call(prompts.CRITIC, context)

    suggestion.verified = bool(result.get("verified", False))
    suggestion.critic_notes = result.get("notes", "")
    if not suggestion.verified:
        failed = result.get("failed_checks", [])
        state["critic_feedback"] = f"{suggestion.critic_notes} Failed: {failed}"
        state["critic_attempts"] = state.get("critic_attempts", 0) + 1

    return state
