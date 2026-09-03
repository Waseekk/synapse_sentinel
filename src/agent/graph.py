"""
Graph assembly.

    retrieve -> classify -> diagnose -> suggest -> critic -+-> END
                              ^                            |
                              +------- rejected -----------+

The exit condition matters more than the loop. After max_critic_retries the
graph stops and emits the incident with its diagnosis, evidence and whatever
suggestion it last produced — verified or not. Suppressing an unverified
suggestion entirely used to be the default, but it left engineers with nothing
to react to on the faults the critic couldn't clear in time. Every surface
that renders a suggestion (email, dashboard) must label review status
("verified against source" vs "UNVERIFIED") so nobody mistakes one for the
other.
"""

from __future__ import annotations

import logging
from functools import partial

from langgraph.graph import END, StateGraph

from src.agent.nodes import AgentState, Reasoner, classify, critic, diagnose, suggest
from src.config import Settings
from src.core.store import IncidentStore
from src.models import CodeRef, ErrorEnvelope
from src.retrieval.ado_repo import RepoReader
from src.retrieval.mdfe_metadata import MdfeMetadataReader

log = logging.getLogger(__name__)


def retrieve(
    state: AgentState,
    repo: RepoReader,
    store: IncidentStore,
    mdfe: MdfeMetadataReader | None = None,
) -> AgentState:
    """Assemble the corpus. Exact lookup first; vector search only adds context.

    Two retrieval paths, because two kinds of platform:

    - Code-driven: the logic is a notebook or pipeline JSON in Git. Read the file.
    - Config-driven: the logic is a row in a metadata table and a target schema.
      Read those. The jar on ADLS is a generic engine and reading it would tell
      you nothing about this run.

    Getting this wrong is silent. A Git-only retriever on a config-driven
    platform returns an empty corpus, and an empty corpus makes the critic
    reject every identifier - so the agent reports "no verified fix" on faults
    it had all the information to solve.
    """
    env = state["envelope"]
    refs: list[CodeRef] = []

    # --- config-driven path ---
    if mdfe and env.mdfe_app_id:
        refs.extend(mdfe.mapping_config(env.mdfe_app_id, env.mdfe_mapping_id))

        # Nothing in the ingest path sets env.target_table today - the driver
        # log doesn't reliably print it. The mapping config just fetched above
        # does, so fall back to reading it from there.
        target_table = env.target_table or mdfe.target_table_for(
            env.mdfe_app_id, env.mdfe_mapping_id
        )
        if target_table:
            schema = mdfe.target_schema(target_table)
            if schema:
                refs.append(schema)

    # --- code-driven path ---
    if env.activity_name:
        ref = repo.activity(env.pipeline_name, env.activity_name)
        if ref:
            refs.append(ref)

    if env.notebook_name:
        cells = repo.notebook_cells(env.notebook_name)
        refs.extend(_relevant_cells(cells, env))

    if not refs:
        ref = repo.pipeline(env.pipeline_name)
        if ref:
            refs.append(ref)

    if not refs:
        log.warning(
            "empty corpus for %s - suggestions will be unverifiable. "
            "Check whether this platform is config-driven and needs a metadata reader.",
            env.fingerprint,
        )

    state["code_refs"] = refs
    state["prior_fixes"] = store.similar_resolved(env.pipeline_name, None)
    state.setdefault("critic_attempts", 0)

    log.info("retrieved %d code references for %s", len(refs), env.fingerprint)
    return state


def _relevant_cells(cells: list[CodeRef], env: ErrorEnvelope, window: int = 1) -> list[CodeRef]:
    """Narrow to the failing cell and its neighbours where the trace names one.

    Feeding forty cells to diagnose a fault in one of them buries the signal.
    """
    trace = (env.spark_trace or "") + env.error_message
    for index, cell in enumerate(cells):
        marker = (cell.locator or "").replace("cell ", "")
        if marker and (f"cell {marker}" in trace or f"line {marker}" in trace):
            start = max(0, index - window)
            return cells[start : index + window + 1]
    return cells[:6]


def _after_critic(state: AgentState, max_retries: int) -> str:
    suggestion = state.get("suggestion")
    if suggestion and suggestion.verified:
        return "done"
    if state.get("critic_attempts", 0) >= max_retries:
        log.warning(
            "%s exhausted critic retries — emitting unverified suggestion",
            state["envelope"].fingerprint,
        )
        return "done"
    return "retry"


def build(
    settings: Settings,
    repo: RepoReader,
    store: IncidentStore,
    mdfe: MdfeMetadataReader | None = None,
    reasoner: Reasoner | None = None,
    critic_reasoner: Reasoner | None = None,
):
    """critic_reasoner defaults to reasoner — one model end to end, unless a
    second, independent reasoner is supplied for the verification step."""
    reasoner = reasoner or Reasoner(settings)
    critic_reasoner = critic_reasoner or reasoner

    graph = StateGraph(AgentState)
    graph.add_node("retrieve", partial(retrieve, repo=repo, store=store, mdfe=mdfe))
    graph.add_node("classify", partial(classify, reasoner=reasoner))
    graph.add_node("diagnose", partial(diagnose, reasoner=reasoner))
    graph.add_node("suggest", partial(suggest, reasoner=reasoner))
    graph.add_node("critic", partial(critic, reasoner=critic_reasoner))

    graph.set_entry_point("retrieve")
    graph.add_edge("retrieve", "classify")
    graph.add_edge("classify", "diagnose")
    graph.add_edge("diagnose", "suggest")
    graph.add_edge("suggest", "critic")
    graph.add_conditional_edges(
        "critic",
        partial(_after_critic, max_retries=settings.max_critic_retries),
        {"retry": "diagnose", "done": END},
    )

    return graph.compile()
