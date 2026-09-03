# Architecture

Synapse Sentinel watches Azure Synapse pipeline runs for failures, explains why they
happened, and proposes a fix as a reviewable diff. It never modifies code — see
[README.md](../README.md) for the three structural controls that make read-only a
guarantee rather than a prompt instruction.

This document covers how the pieces fit together and what each important file does.

## High-level flow

```
poll run history ──► redact ──► fingerprint ──► dedup gate ──┬─ known ─► occurrence comment
                                                              │
                                                              └─ new ──► retrieve
                                                                           ↓
                                         ADO Boards ◄── critic ◄── suggest ◄── diagnose ◄── classify
                                                          │                       ↑
                                                          └──── rejected ─────────┘
```

1. **Poll.** `SynapseClient` queries Synapse run history for failed pipeline
   runs, then failed activities within each run, then (for notebooks) the
   Spark application trace — three API hops to get from "a run failed" to the
   actual Python/SQL error.
2. **Redact.** Every error string and trace is scrubbed of policy numbers,
   national IDs, and other identifying values before it is persisted or sent
   to a model.
3. **Fingerprint.** The cleaned error is normalized into a stable hash that
   ignores GUIDs, timestamps, row numbers and other noise that varies between
   otherwise-identical failures.
4. **Dedup gate.** `IncidentStore.record_occurrence` looks the fingerprint up
   in Postgres. A known fault short-circuits straight to an occurrence
   comment on the existing ticket — no model call. A new fault proceeds into
   the agent graph.
5. **Agent graph** (LangGraph): `retrieve → classify → diagnose → suggest →
   critic`, looping back to `diagnose` on rejection, up to
   `max_critic_retries` times.
6. **Emit.** The result — diagnosis plus a suggestion that is either
   "verified against source" or explicitly labeled "UNVERIFIED" — is saved to
   Postgres, filed as an Azure DevOps bug (tagged with the fingerprint for
   dedup that survives restarts), and optionally emailed.
7. **Dashboard.** `GET /incidents` renders the incident table straight out of
   Postgres, with inline Accept/Reject/Modified feedback buttons that close
   the loop (`POST /feedback`).

## Directory layout

```
src/
  main.py                    FastAPI app: scheduler, dashboard, /poll, /feedback
  config.py                  Settings, loaded entirely from environment
  models.py                  Domain models — the contract every stage speaks
  core/
    guard.py                 Per-host HTTP allowlist — the read-only guarantee
    redact.py                Strips PII/data values before anything is persisted or modeled
    fingerprint.py            Stable fault identity from a noisy error message
    log_context.py            Extracts preceding log events; sets a severity floor
    store.py                  Postgres incident store + the dedup gate
  ingest/
    synapse_client.py         queryPipelineRuns → queryActivityruns → Spark trace
    poller.py                 Sentinel — the real orchestration loop
    demo_poller.py            DemoPoller — same shape, synthetic faults, no live tenant
    demo_fixtures.py          Synthetic fault fixtures used by demo_poller.py
  retrieval/
    ado_repo.py                Git-backed code lookup (code-driven platforms)
    mdfe_metadata.py           Config-table + schema lookup (config-driven platforms)
  agent/
    prompts.py                 The four prompts: classify, diagnose, suggest, critic
    nodes.py                   Node implementations + the Reasoner (Azure OpenAI client)
    graph.py                   LangGraph wiring: retrieve → classify → diagnose → suggest → critic
  emit/
    ado_boards.py               Files/updates the Azure DevOps bug (the one outbound write)
    email.py                    Optional email notification, same body as the ADO ticket
sql/schema.sql                 incident, occurrence, poll_cursor tables + Power BI views
tests/                          10+ tests over fingerprinting, redaction, the guard, retrieval, ingest
demo_*.py                       Standalone scripts that run the graph outside Docker (see below)
docs/architecture.md            This file
docs/architecture.svg           Diagram referenced from README.md
```

## What each important file does

### Entry point

**`src/main.py`** — the FastAPI app. On startup it tries to construct a real
`Sentinel` (requires a live Synapse/ADO connection, since MSAL does tenant
discovery at `__init__`). If that fails and `OPENAI_API_KEY` is set, it falls
back to `DemoPoller` (synthetic faults, public OpenAI) so the scheduler still
has something real to run; otherwise it runs dashboard-only against whatever
is already in Postgres. It exposes:
- `GET /health` — liveness.
- `POST /poll` — trigger a poll cycle immediately (background task).
- `POST /feedback` — record an engineer's accepted/rejected/modified verdict
  on a suggestion; this both closes the acceptance-rate metric and feeds the
  "previously accepted fixes" context back into future prompts.
- `GET /incidents`, `GET /incidents/{fingerprint}` — a self-contained HTML
  dashboard (inline CSS/JS, no frontend build) showing incident stats, review
  status, and a live status bar reporting whether the scheduler is actually
  polling.
- An APScheduler background job runs `sentinel.run_once()` every
  `poll_interval_seconds`.

**`src/config.py`** — a single `pydantic-settings` `Settings` class. Every
credential, endpoint and tuning knob (poll interval, retry counts,
escalation threshold) comes from the environment / `.env`; nothing is
hard-coded. `get_settings()` is `lru_cache`d so it's read once per process.

**`src/models.py`** — the domain models every stage passes around:
- `ErrorEnvelope` — one normalized failure (produced by ingest, consumed by
  everything downstream).
- `CodeRef` — a precise pointer into retrieved code/config, tagged with its
  `source` (`ado_repo` / `mdfe_config` / `delta_schema` / `runtime_log`) so
  the model and critic know where each piece of context came from.
- `Diagnosis`, `Suggestion` — the agent's output at each stage.
- `Incident` — the persisted, aggregated record (fingerprint + occurrence
  count + latest diagnosis/suggestion + linked work item).

### `src/core/` — cross-cutting guarantees

- **`guard.py`** — `GuardedClient` wraps `httpx` with a per-host method and
  path allowlist. Three sessions are defined: `synapse_session` (read-only,
  path-restricted even though POST is used for queries), `repo_session`
  (GET-only against ADO Git), and `boards_session` (the *only* session
  allowed to POST/PATCH, scoped to `/_apis/wit/` — it cannot reach the Git
  API even though both live on `dev.azure.com`). This is the enforcement
  layer behind the "read-only is structural" claim in the README.
- **`redact.py`** — `redact()` replaces PII-shaped values (emails, national
  IDs, phone numbers, card numbers, policy numbers, quoted literal values)
  with type placeholders before anything is stored or sent to a model.
  `redact_code()` is a lighter pass for source files that only masks secrets
  and long digit runs, since the critic needs real identifiers intact to
  verify anything.
- **`fingerprint.py`** — `compute()` produces a stable 16-character hash from
  pipeline name, activity name, error code, and a normalized error
  message/trace. `normalize()` strips GUIDs, timestamps, row/partition
  numbers, URIs, hex, and IPs, while carefully *keeping* quoted tokens that
  look like schema identifiers (e.g. `'DDS_AL_NEWFLD'`) rather than masking
  them — otherwise every varchar-limit fault across every column would
  collapse into one incident.
- **`log_context.py`** — `extract()` scans the driver log preceding an error
  line for signals (truncate committed, overwrite mode, missing DQ rules, row
  counts, mapping/app IDs, etc.) and `severity_floor()` derives a minimum
  severity from them — e.g. a truncate that committed before a failing write
  means the target table is now empty, which is critical regardless of how
  mild the error text reads. The agent may raise this floor, never lower it.
- **`store.py`** — `IncidentStore` wraps Postgres. `record_occurrence()` is
  the dedup gate: a new fingerprint inserts an incident row and returns
  `(True, None)`; a known one increments the occurrence count and returns
  `(False, existing_row)`, skipping retrieval and the model entirely.
  `similar_resolved()` supplies past accepted fixes back into the prompt
  context.

### `src/ingest/` — getting failures out of Synapse

- **`synapse_client.py`** — `SynapseClient.collect()` is the ingestion
  pipeline: `failed_pipeline_runs()` → `failed_activities()` → (for notebook
  activities) `spark_trace()`, then redaction, log-context extraction, and
  fingerprinting, assembled into `ErrorEnvelope` objects. Auth is MSAL
  client-credentials against the Synapse workspace scope.
- **`poller.py`** — `Sentinel`, the real orchestration loop. `run_once()`
  pulls failures since the last cursor, and for each one either files a new
  incident through the agent graph (`_analyse_and_file`) or handles a known
  one cheaply (`_handle_known` — add an occurrence comment, or escalate a
  warning once a fault has recurred `escalate_after_occurrences` times
  without the fix being applied).
- **`demo_poller.py`** / **`demo_fixtures.py`** — `DemoPoller` mirrors
  `Sentinel`'s `run_once()` shape but cycles through two synthetic fixtures
  (a varchar-overflow MDFE fault and a KeyError notebook fault) instead of
  calling a live Synapse tenant, using public OpenAI instead of in-tenant
  Azure OpenAI. This is what keeps the dashboard populated in environments
  with no real Azure tenant configured. Cost stays bounded because
  fingerprinting still dedupes — only the first occurrence of each fixture
  ever reaches the model.

### `src/retrieval/` — getting the code/config a failure needs

Two retrieval paths exist because two kinds of platform exist, and picking
the wrong one fails *silently* (empty corpus → critic rejects every
identifier → "no verified fix" filed on a fault that had everything needed
to solve it):

- **`ado_repo.py`** — `RepoReader`, for **code-driven** platforms where logic
  lives in a notebook/pipeline JSON in Git. Does exact structural lookup
  first (a failure names its pipeline and activity, which map to a known
  path — no embedding needed), narrowed to the failing activity node or
  notebook cell rather than the whole file.
- **`mdfe_metadata.py`** — `MdfeMetadataReader`, for **config-driven**
  platforms (like MetLife's MDFE) where the executing code is a generic
  compiled engine and the actual behavior lives in a metadata table
  (`mdfe.MDFECONFIGS`) plus the target Delta schema. Connects read-only
  (`SET TRANSACTION READ ONLY`) and reads the mapping config narrowed to the
  failing mapping ID, plus the target table's column types — the artifact
  that matters most for length/type/nullability failures and exists in no
  repository.

### `src/agent/` — the LangGraph reasoning pipeline

- **`prompts.py`** — the four system prompts (`CLASSIFY`, `DIAGNOSE`,
  `SUGGEST`, `CRITIC`), each constrained to return JSON only and each told
  explicitly what it may not invent (no identifiers outside the supplied
  code, no speculation about unseen code, no silently discarding data).
- **`nodes.py`** — implements each graph node against a shared `AgentState`
  TypedDict, plus `Reasoner` (the Azure OpenAI client wrapper; every node
  takes a `Reasoner` instance as a parameter rather than importing one
  directly, which is what makes it possible to hand `critic` a different
  instance than the rest — see `graph.py`). Notable behavior:
  - `classify` sorts every fault into one of five categories: `data_quality`,
    `config`, `capacity`, `code_defect`, `transient_infra`. The first four are
    **persistent** — the cause doesn't change between one attempt and the
    next, so every retry (the activity's own built-in retry policy, or the
    next scheduled trigger run entirely) fails identically, and the
    fingerprint recurs until someone actually fixes the pipeline/notebook/
    schema. `transient_infra` is the deliberate exception — a network blip, a
    momentary Spark-pool capacity shortage, a throttling hit — conditions
    that may simply be gone by the next attempt, which is why Synapse has
    activity-level retry in the first place. This category exists so a fault
    that shows up once and never repeats isn't escalated the same way a
    genuinely recurring one is.
  - `classify` also lets the log-context severity floor override the model's
    severity if the model rated it lower.
  - `critic` verifies in two layers: a **deterministic** check first (every
    identifier the suggestion claims to use must appear literally in the
    retrieved code — reject immediately if not, no model call needed for
    this check), then an adversarial model pass checking diff applicability,
    root-cause relevance, and data-loss risk.
- **`graph.py`** — `build()` wires the nodes into a `StateGraph`:
  `retrieve → classify → diagnose → suggest → critic`, with a conditional
  edge back to `diagnose` on rejection (carrying `critic_feedback` so the
  retry doesn't repeat the same mistake) until `max_critic_retries` is hit,
  at which point the graph ends and emits whatever suggestion it has —
  labeled unverified. `retrieve()` here is also where the two retrieval
  paths (Git vs. MDFE) are combined and where the empty-corpus warning is
  logged. `build()` also takes an optional `critic_reasoner`, separate from
  the main `reasoner` — it defaults to the same reasoner (one model end to
  end, current production behaviour) but lets the adversarial model pass run
  on a genuinely different model/vendor than the one that produced the
  suggestion, so a systematic blind spot in one provider's model can't
  rubber-stamp its own mistake. See `demo_anthropic_critic.py`.

### `src/emit/` — the one outbound write, and notification

- **`ado_boards.py`** — `BoardsWriter.create_bug()` files a `$Bug` work item
  via JSON Patch, tagging it `fp:{fingerprint}` and querying WIQL for that
  tag before creating anything — this is what makes dedup survive process
  restarts and database loss, since the board itself becomes the source of
  truth for "has this already been filed." `add_occurrence_comment()` posts
  a comment instead of a new ticket on repeat occurrences. `_render_body()`
  is the shared HTML incident narrative reused by email.
- **`email.py`** — `EmailWriter.send_suggestion()` sends the same
  `_render_body()` HTML over SMTP (Gmail). No-ops silently if SMTP env vars
  aren't set.

### `sql/schema.sql`

Defines `incident` (one row per fingerprint, including the `outcome` column
that `POST /feedback` writes), `occurrence` (one row per raw failure, so
trend data survives incident collapsing), and `poll_cursor` (watermark so
restarts don't replay or skip). Also defines the two views Power BI binds to:
`v_incident_daily` (failure counts by day/pipeline/category/severity) and
`v_agent_quality` (accepted/rejected/modified counts, unverified-suggestion
count, and mean time to resolution) — the acceptance-rate number from
`v_agent_quality` is called out in the README as the metric that actually
matters.

### Top-level demo scripts

These are standalone entry points for exercising the graph without the full
Docker stack — each docstring explains its exact scope, summarized here:

- **`demo_local_pipeline.py`** — replays the real 2026-08-01 MDFE incident
  through the full graph, writing a real Postgres `incident` row (browsable
  at `/incidents`) and sending real email if SMTP is configured. Synapse/ADO
  connectivity and MDFE config are stubbed.
- **`demo_github_models.py`** — same incident, but fully in-memory (no
  Postgres, no ADO) and using GitHub Models instead of Azure OpenAI, for
  running the graph with zero live infrastructure.
- **`demo_code_defect.py`** — a second, different scenario: a plain code
  defect (mistyped column) rather than a data-quality overflow, chosen
  because it has an unambiguous one-line fix and so demonstrates the
  critic's *verified* path end-to-end (the varchar-overflow scenario never
  gets a diff, by design, since every fix there is a data-loss tradeoff).
- **`demo_anthropic_critic.py`** — same MDFE incident again, but the
  suggester (OpenAI) and critic (Anthropic Claude) are two different
  providers instead of one model grading its own output — demonstrates
  `graph.py`'s `critic_reasoner` param.
- **`src/ingest/demo_fixtures.py`** vs. the demo scripts above: the fixtures
  module is duplicated inside `src/` (rather than imported from these root
  scripts) specifically because it needs to ship inside the Docker image —
  the `Dockerfile` only `COPY`s `src/` and `sql/`, not the repo root.

## Deployment

- **`Dockerfile`** — `python:3.12-slim`, installs `requirements.txt`, copies
  in `src/` and `sql/`, runs `uvicorn src.main:app` on port 8080.
- **`docker-compose.yml`** — three services: `postgres` (schema
  auto-initialized from `sql/schema.sql` on first boot), `qdrant` (vector
  store, provisioned for future similarity-search use), and `sentinel` (the
  app itself, host port 8090 → container port 8080).
- **`.env.example`** — template for every setting in `config.py`: Azure SPN
  credentials, Synapse workspace, ADO org/repo/PATs, Azure OpenAI endpoint,
  Postgres DSN, and the optional MDFE DSN / SMTP / OpenAI fallback settings.

## Tests

`tests/` covers fingerprinting and redaction stability, the HTTP guard's
allowlist enforcement, retrieval wiring (`test_retrieve_wiring.py`), ingest
wiring (`test_ingest_wiring.py`), and an end-to-end replay of the real MDFE
incident fixture (`test_mdfe_incident.py`, backed by
`tests/fixtures/mdfe_lldalpmfbd_cdz1.log`).
