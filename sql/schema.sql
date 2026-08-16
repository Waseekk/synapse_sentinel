-- Incident store. Power BI reads this, not Boards.
-- Boards is the workflow surface; this table is the semantic layer.

CREATE TABLE IF NOT EXISTS incident (
    fingerprint          TEXT PRIMARY KEY,
    pipeline_name        TEXT        NOT NULL,
    activity_name        TEXT,
    activity_type        TEXT,
    notebook_name        TEXT,
    error_code           TEXT,
    sample_message       TEXT        NOT NULL,   -- redacted
    category             TEXT,
    severity             TEXT,
    root_cause           TEXT,
    suggestion_summary   TEXT,
    suggestion_diff      TEXT,
    expected_improvement TEXT,
    confidence           REAL,
    verified             BOOLEAN     NOT NULL DEFAULT FALSE,
    work_item_id         INTEGER,
    occurrences          INTEGER     NOT NULL DEFAULT 1,
    first_seen           TIMESTAMPTZ NOT NULL,
    last_seen            TIMESTAMPTZ NOT NULL,
    resolved_at          TIMESTAMPTZ,
    -- the only honest measure of whether the agent is useful
    outcome              TEXT CHECK (outcome IN ('accepted','rejected','modified','pending'))
                         DEFAULT 'pending'
);

CREATE INDEX IF NOT EXISTS idx_incident_last_seen ON incident (last_seen DESC);
CREATE INDEX IF NOT EXISTS idx_incident_pipeline  ON incident (pipeline_name);
CREATE INDEX IF NOT EXISTS idx_incident_outcome   ON incident (outcome);

-- Every individual failure, so occurrence trends survive incident collapsing.
CREATE TABLE IF NOT EXISTS occurrence (
    id              BIGSERIAL PRIMARY KEY,
    fingerprint     TEXT        NOT NULL REFERENCES incident (fingerprint) ON DELETE CASCADE,
    run_id          TEXT        NOT NULL,
    activity_run_id TEXT,
    failed_at       TIMESTAMPTZ NOT NULL,
    UNIQUE (run_id, activity_run_id)
);

CREATE INDEX IF NOT EXISTS idx_occurrence_fp   ON occurrence (fingerprint, failed_at DESC);

-- Watermark cursor so restarts do not replay or skip.
CREATE TABLE IF NOT EXISTS poll_cursor (
    id           INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    last_polled  TIMESTAMPTZ NOT NULL
);

-- Views Power BI binds to.
CREATE OR REPLACE VIEW v_incident_daily AS
SELECT date_trunc('day', o.failed_at) AS day,
       i.pipeline_name,
       i.category,
       i.severity,
       count(*) AS failures,
       count(DISTINCT i.fingerprint) AS distinct_faults
FROM occurrence o
JOIN incident i USING (fingerprint)
GROUP BY 1, 2, 3, 4;

CREATE OR REPLACE VIEW v_agent_quality AS
SELECT count(*) FILTER (WHERE outcome = 'accepted')                  AS accepted,
       count(*) FILTER (WHERE outcome = 'rejected')                  AS rejected,
       count(*) FILTER (WHERE outcome = 'modified')                  AS modified,
       count(*) FILTER (WHERE verified IS FALSE)                     AS unverified_suggestions,
       avg(EXTRACT(EPOCH FROM (resolved_at - first_seen)) / 3600.0)  AS mttr_hours
FROM incident;
