"""Domain models. The error envelope is the contract every stage speaks."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field


class Category(StrEnum):
    DATA_QUALITY = "data_quality"
    CONFIG_AUTH = "config_auth"
    CAPACITY = "capacity"
    CODE_DEFECT = "code_defect"
    TRANSIENT = "transient"
    UNKNOWN = "unknown"


class Severity(StrEnum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class ErrorEnvelope(BaseModel):
    """One failure, normalized. Produced by ingest, consumed by everything after."""

    run_id: str
    activity_run_id: str | None = None
    pipeline_name: str
    activity_name: str | None = None
    activity_type: str | None = None          # ExecuteNotebook, Copy, SqlPoolStoredProcedure...
    notebook_name: str | None = None
    error_code: str | None = None
    error_message: str                         # already redacted
    failure_type: str | None = None
    failed_at: datetime
    fingerprint: str = ""

    # populated when the activity is a Spark notebook and the real trace
    # lives in the application rather than the activity record
    spark_trace: str | None = None

    # what the job had already done when it died. Severity is derived from this,
    # not from the error text - a varchar overflow after a committed TRUNCATE is
    # a different incident from the same overflow on an append-only sink.
    log_context: str | None = None
    severity_floor: str | None = None
    destructive_before_failure: bool = False
    mdfe_app_id: str | None = None
    mdfe_mapping_id: str | None = None
    target_table: str | None = None


class CodeRef(BaseModel):
    """A precise pointer into the codebase, so suggestions can be checked."""

    path: str                                  # /notebook/silver_policy_load.json
    locator: str | None = None                 # cell 7, activity "Copy to Bronze"
    content: str
    source: str = "ado_repo"                   # ado_repo | mdfe_config | delta_schema | runtime_log


class Diagnosis(BaseModel):
    category: Category
    severity: Severity
    root_cause: str
    evidence: list[str] = Field(default_factory=list)
    confidence: float = 0.0


class Suggestion(BaseModel):
    summary: str
    diff: str                                  # unified diff, text only, never applied
    rationale: str
    expected_improvement: str
    identifiers_used: list[str] = Field(default_factory=list)
    verified: bool = False
    critic_notes: str | None = None


class Incident(BaseModel):
    fingerprint: str
    envelope: ErrorEnvelope
    occurrences: int = 1
    first_seen: datetime
    last_seen: datetime
    diagnosis: Diagnosis | None = None
    suggestion: Suggestion | None = None
    work_item_id: int | None = None
    served_from_cache: bool = False
