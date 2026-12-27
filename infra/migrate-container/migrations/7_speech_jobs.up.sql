-- New speech lifecycle. Legacy rows and historical migrations are unchanged.
CREATE TABLE speech_jobs (
    job_id TEXT PRIMARY KEY,
    dedup_key TEXT NOT NULL UNIQUE,
    audio_id TEXT NOT NULL,
    owner_user_id TEXT NOT NULL,
    processing_version TEXT NOT NULL,
    request JSONB NOT NULL CHECK (octet_length(request::text) <= 65536),
    state TEXT NOT NULL DEFAULT 'queued' CHECK (state IN ('queued','running','completed','failed','cancelled')),
    generation BIGINT NOT NULL DEFAULT 0,
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    cancel_requested_at TIMESTAMPTZ,
    cancel_acknowledged_at TIMESTAMPTZ,
    artifact JSONB,
    preview JSONB,
    failure_stage TEXT,
    failure_retryable BOOLEAN NOT NULL DEFAULT FALSE,
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    processing_started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    CHECK ((state = 'running') = (lease_owner IS NOT NULL AND lease_until IS NOT NULL)),
    CHECK ((state = 'completed') = (artifact IS NOT NULL AND preview IS NOT NULL)),
    CHECK ((state IN ('completed','failed','cancelled')) = (finished_at IS NOT NULL))
);
CREATE INDEX speech_jobs_owner_audio ON speech_jobs(owner_user_id,audio_id,accepted_at DESC);
CREATE INDEX speech_jobs_recovery ON speech_jobs(lease_until) WHERE state='running';

-- Attempt budgets belong to stages, not whole-job redelivery counts.
CREATE TABLE speech_job_stages (
    job_id TEXT NOT NULL REFERENCES speech_jobs(job_id),
    stage TEXT NOT NULL,
    input_sha256 TEXT NOT NULL CHECK (input_sha256 ~ '^[a-f0-9]{64}$'),
    attempt_count INTEGER NOT NULL CHECK (attempt_count BETWEEN 1 AND 3),
    state TEXT NOT NULL CHECK (state IN ('running','completed','failed')),
    artifact JSONB,
    retryable BOOLEAN NOT NULL DEFAULT FALSE,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    next_attempt_at TIMESTAMPTZ,
    PRIMARY KEY(job_id,stage),
    CHECK ((state = 'completed') = (artifact IS NOT NULL))
);

-- Completed attempt records are retained when the current stage is retried.
CREATE TABLE speech_stage_attempts (
    job_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    attempt_number INTEGER NOT NULL CHECK (attempt_number BETWEEN 1 AND 3),
    lease_generation BIGINT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('running','completed','failed','interrupted')),
    reason TEXT NOT NULL DEFAULT '' CHECK (reason IN ('','completed','recovered','dependency_unavailable','invalid_input','model_failure','timed_out','cancelled','storage_failure','fusion_failure','resource_limit','worker_lost')),
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    retryable BOOLEAN NOT NULL DEFAULT FALSE,
    next_attempt_at TIMESTAMPTZ,
    PRIMARY KEY(job_id,stage,attempt_number),
    FOREIGN KEY(job_id,stage) REFERENCES speech_job_stages(job_id,stage),
    CHECK ((state='running') = (finished_at IS NULL)),
    CHECK ((state='running') = (reason=''))
);

-- Preserve current done=documents-ready behavior. Speech completion alone is
-- canonical readiness, while .14/.15 own downstream document/API readiness.
CREATE VIEW results_with_speech_status AS
SELECT r.result_id,r.audio_id,r.workspace_id,r.upload_user_id,r.summary_key,r.transcript_key,
       CASE WHEN j.state IN ('failed','cancelled') THEN 'failed'
            WHEN j.state IN ('queued','running') THEN 'pending'
            ELSE r.status END AS status,r.created_at
FROM results r
LEFT JOIN LATERAL (
    SELECT state FROM speech_jobs
    WHERE audio_id=r.audio_id::text AND owner_user_id=r.upload_user_id::text
    ORDER BY accepted_at DESC,job_id DESC LIMIT 1
) j ON TRUE;
