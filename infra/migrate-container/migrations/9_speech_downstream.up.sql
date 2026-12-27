ALTER TABLE speech_jobs ADD COLUMN audio_duration_us BIGINT CHECK(audio_duration_us>0);
-- Additive V2 storage; legacy UUID results and their access semantics remain.
CREATE TABLE speech_downstream_inbox (
 consumer TEXT NOT NULL CHECK(consumer IN ('results','summary')),
 event_id TEXT NOT NULL,
 payload_sha256 TEXT NOT NULL,
 job_id TEXT NOT NULL REFERENCES speech_jobs(job_id),
 committed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(consumer,event_id),
 UNIQUE(consumer,job_id)
);
CREATE TABLE speech_results (
 job_id TEXT PRIMARY KEY REFERENCES speech_jobs(job_id),
 audio_id TEXT NOT NULL,
 owner_user_id TEXT NOT NULL,
 workspace_id TEXT,
 processing_version TEXT NOT NULL,
 ready_event JSONB NOT NULL,
 deleted_at TIMESTAMPTZ,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(audio_id,owner_user_id,processing_version)
);
CREATE INDEX speech_results_owner_audio ON speech_results(owner_user_id,audio_id,created_at DESC);
CREATE TABLE speech_summaries (
 job_id TEXT PRIMARY KEY REFERENCES speech_jobs(job_id),
 ready_event JSONB NOT NULL,
 transcript_text BYTEA NOT NULL,
 transcript_pdf BYTEA,
 summary_text BYTEA,
 summary_pdf BYTEA,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','ready','failed')),
 error_code TEXT,
 summary_document_attempts INTEGER NOT NULL DEFAULT 0 CHECK(summary_document_attempts BETWEEN 0 AND 3),
 document_attempts INTEGER NOT NULL DEFAULT 0 CHECK(document_attempts BETWEEN 0 AND 3),
 next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 finished_at TIMESTAMPTZ,
 CHECK ((status='pending')=(finished_at IS NULL)),
 CHECK (status!='ready' OR (summary_text IS NOT NULL AND summary_pdf IS NOT NULL AND transcript_pdf IS NOT NULL))
);
CREATE TABLE speech_summary_chunks (
 job_id TEXT NOT NULL REFERENCES speech_summaries(job_id),
 chunk_index INTEGER NOT NULL,
 input_sha256 TEXT NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 3),
 output_text BYTEA,
 PRIMARY KEY(job_id,chunk_index)
);
CREATE TABLE speech_summary_outbox (
 event_id TEXT PRIMARY KEY,
 job_id TEXT NOT NULL UNIQUE REFERENCES speech_summaries(job_id),
 payload BYTEA NOT NULL CHECK(octet_length(payload) BETWEEN 1 AND 65536),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 published_at TIMESTAMPTZ
);
CREATE TABLE speech_downstream_dead_letters (
 consumer TEXT NOT NULL,
 payload_sha256 TEXT NOT NULL,
 reason TEXT NOT NULL CHECK(reason IN ('malformed','conflict','artifact_invalid')),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(consumer,payload_sha256)
);

-- Tombstones prevent replay/recovery from resurrecting a deleted V2 result.
CREATE TABLE speech_result_deletions (
 audio_id TEXT NOT NULL,
 owner_user_id TEXT NOT NULL,
 deleted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(audio_id,owner_user_id)
);
