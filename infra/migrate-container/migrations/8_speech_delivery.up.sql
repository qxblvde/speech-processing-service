CREATE TABLE speech_outbox (
    event_id TEXT PRIMARY KEY,
    job_id TEXT REFERENCES speech_jobs(job_id),
    subject TEXT NOT NULL CHECK(subject IN ('speech.job.requested.v2','speech.transcript.ready.v2','speech.transcript.failed.v2')),
    payload BYTEA NOT NULL CHECK(octet_length(payload) BETWEEN 1 AND 65536),
    payload_sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    published_at TIMESTAMPTZ,
    publish_attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ DEFAULT clock_timestamp(),
    last_reason TEXT NOT NULL DEFAULT ''
);
CREATE INDEX speech_outbox_pending ON speech_outbox(next_attempt_at) WHERE published_at IS NULL;
CREATE INDEX speech_outbox_job_subject ON speech_outbox(job_id,subject);
CREATE TABLE speech_inbox (
    event_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES speech_jobs(job_id),
    payload_sha256 TEXT NOT NULL,
    delivery_count INTEGER NOT NULL DEFAULT 0 CHECK(delivery_count BETWEEN 0 AND 32),
    state TEXT NOT NULL DEFAULT 'processing' CHECK(state IN ('processing','completed','failed')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE speech_dead_letters (
    id TEXT PRIMARY KEY,
    event_id TEXT,
    job_id TEXT,
    subject TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    reason TEXT NOT NULL CHECK(reason IN ('malformed','conflict','delivery_exhausted','processing_failed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
