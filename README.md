# Synapse Sentinel

An agent that watches Azure Synapse for failures, explains why they happened, and proposes fixes as reviewable diffs. It holds read-only access to the codebase and cannot modify it.

![architecture](docs/architecture.svg)

---

## The three ideas worth defending in a review

**1. Read-only is structural, not prompted.**

Three independent controls have to fail before this system can change code:

| Layer | Control |
|---|---|
| IAM | Service principal holds Reader on the workspace; repo token is scoped to Code (Read) |
| Toolbelt | No node in the agent graph is handed a write function |
| HTTP | `core/guard.py` enforces a per-host method and path allowlist on every outbound call |

A prompt instruction is not on that list, because it isn't a control. Boards is the single outbound write in the system, on a separate credential — and it still can't reach the Git API even though both live on `dev.azure.com`.

**2. Fingerprinting is the cost model.**

A pipeline retrying hourly produces ~72 failure records overnight from one broken column. Without a stable fingerprint that's 72 work items on Monday and 72 model calls billed. `core/fingerprint.py` strips everything that varies between occurrences — GUIDs, timestamps, row numbers, partition paths, quoted literals, generic Spark frames — and keeps what identifies the fault. Known hash means no retrieval, no model call, no new ticket: just an occurrence comment and a counter.

**3. The critic can refuse.**

The worst failure mode for a suggestion agent is a confident diff referencing a column nobody created. `agent/nodes.py:critic` verifies deterministically first — every identifier the model claims to use must appear literally in the retrieved code — then runs an adversarial model pass. After two rejections the graph exits and files the ticket with diagnosis and evidence but **no** suggestion. A ticket saying "here's the failing cell, here's the trace, no verified fix" is useful. A wrong fix costs an engineer twenty minutes and costs the system its credibility.

---

## Flow

```
poll run history ──► redact ──► fingerprint ──► dedup gate ──┬─ known ─► occurrence comment
                                                             │
                                                             └─ new ──► retrieve
                                                                          ↓
                                        ADO Boards ◄── critic ◄── suggest ◄── diagnose ◄── classify
                                                         │                       ↑
                                                         └──── rejected ─────────┘
```

## What's here

```
src/
  config.py                 settings from environment
  models.py                 the error envelope every stage speaks
  core/
    guard.py                per-host HTTP allowlist — the read-only guarantee
    redact.py               strips policy numbers and row values before the model
    fingerprint.py          stable fault identity
    store.py                incidents, occurrences, the dedup gate
  ingest/
    synapse_client.py       queryPipelineRuns → queryActivityruns → Spark trace
    poller.py               the orchestration loop
  retrieval/
    ado_repo.py             structural lookup, cell-level notebook unpacking
  agent/
    prompts.py  nodes.py  graph.py
  emit/
    ado_boards.py           $Bug via JSON Patch, WIQL dedup on the fingerprint tag
sql/schema.sql              incident store + the views Power BI binds to
tests/test_core.py          10 tests over fingerprinting, redaction, the guard
docs/architecture.svg
```

## Run it

```bash
cp .env.example .env      # fill in the SPN, PATs and AOAI endpoint
docker compose up -d
curl -X POST localhost:8080/poll
python -m pytest tests/ -q
```

## Retrieval depends on how the platform is built

Two paths, and picking the wrong one fails silently.

**Code-driven** — logic is a notebook or pipeline JSON in Git. `retrieval/ado_repo.py` reads the file.

**Config-driven** — logic is a row in a metadata table plus a target schema. `retrieval/mdfe_metadata.py` reads those. On MetLife's MDFE the executing code is `com.metlife.mdfe.processors.MdfeProcessor` inside a shaded jar on ADLS: unreadable, and not where behaviour is defined anyway. The jar is a generic engine; what it does on a given run comes from `mdfe.MDFECONFIGS.MetadataJson`, the Delta target schema, and a properties file.

Why the failure is silent: a Git-only retriever on a config-driven platform returns an empty corpus, the critic then rejects every identifier for not appearing in it, and the agent files "no verified fix" on faults it had everything needed to solve. `retrieve()` logs a warning when the corpus comes back empty.

## Severity comes from preceding events, not the error line

Built from a real incident (`tests/fixtures/mdfe_lldalpmfbd_cdz1.log`):

```
09:29:48  Do TRUNCATE + APPEND
09:29:50  Truncating table.
09:37:27  ERROR [DELTA_EXCEED_CHAR_VARCHAR_LIMIT] ... length('DDS_AL_NEWFLD') <= 50
```

The error line alone reads as a medium data-quality fault. But truncate committed 457 seconds before the write failed, so the target table is empty and downstream consumers read zero rows rather than an error. `core/log_context.py` extracts a window of preceding events, flags destructive operations, and returns a **severity floor** the model may raise but not lower.

## Notes that will come up

**Ingestion path.** Polling `queryPipelineRuns` only sees failures that went through a pipeline. Ad-hoc serverless SQL failures and manually-run notebooks are invisible to it — that's a deliberate v1 boundary, and Log Analytics diagnostic settings are the phase-2 answer. Worth naming before someone else does.

**Code outside the repo.** Stored procedures live in the dedicated SQL pool, Spark jobs reference wheels on ADLS, external tables point at schemas nobody versioned. None of that is in the Synapse Git repo. Each needs its own collector or the agent reasons confidently about code it has never seen.

**Redaction is not optional.** Synapse error messages quote the data that broke the job. In an insurance workspace that means policy numbers and national IDs travelling inside error strings. `redact()` runs at ingest, before anything is persisted or sent — and the model endpoint is Azure OpenAI in-tenant, not a public one.

**Power BI reads Postgres, not Boards.** Boards is the workflow surface; the incident table is the semantic layer, carrying the work item ID as a column. `v_incident_daily` and `v_agent_quality` are the binding points.

**The metric that matters** is suggestion acceptance rate, via `POST /feedback`. Volume and MTTR are easy to make look good. Acceptance rate is the only number that says whether engineers actually trust the output — and it doubles as the retrieval corpus of past accepted fixes that makes the agent improve.
