-- TASK-002.37: no authority is backfilled from historical events or key-only rows.
CREATE TABLE audio_source_versions (
 audio_id TEXT PRIMARY KEY, owner_user_id TEXT NOT NULL, workspace_id TEXT,
 object_key TEXT NOT NULL UNIQUE, version_id TEXT NOT NULL CHECK(version_id<>'' AND version_id<>'null'),
 sha256 TEXT NOT NULL CHECK(sha256 ~ '^[a-f0-9]{64}$'), byte_size BIGINT NOT NULL CHECK(byte_size>0),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), tombstoned_at TIMESTAMPTZ,
 deleted_at TIMESTAMPTZ, cleanup_error BOOLEAN NOT NULL DEFAULT false
);
CREATE TABLE audio_processing_grants (
 grant_id TEXT PRIMARY KEY CHECK(length(grant_id)=43),
 job_id TEXT NOT NULL REFERENCES speech_jobs(job_id), audio_id TEXT NOT NULL REFERENCES audio_source_versions(audio_id),
 processing_version TEXT NOT NULL, caller_principal TEXT NOT NULL,
 operation TEXT NOT NULL DEFAULT 'audio.read.for_processing' CHECK(operation='audio.read.for_processing'),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 not_after TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()+interval '24 hours',
 revoked_at TIMESTAMPTZ, read_count INTEGER NOT NULL DEFAULT 0 CHECK(read_count BETWEEN 0 AND 20),
 active_attempt TEXT, lease_until TIMESTAMPTZ, lease_fingerprint TEXT,
 CHECK ((active_attempt IS NULL)=(lease_until IS NULL)),
 CHECK(not_after<=created_at+interval '24 hours')
);
CREATE UNIQUE INDEX processing_grant_active_job ON audio_processing_grants(job_id) WHERE revoked_at IS NULL;
CREATE TABLE audio_read_attempts (
 attempt_id TEXT PRIMARY KEY, grant_id TEXT NOT NULL REFERENCES audio_processing_grants(grant_id),
 fingerprint TEXT NOT NULL, started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), ended_at TIMESTAMPTZ
);
ALTER TABLE speech_jobs ADD COLUMN authorization_failure BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE speech_jobs ADD COLUMN grant_generation BIGINT NOT NULL DEFAULT 0;
CREATE TABLE audio_grant_resumes (
 owner_user_id TEXT NOT NULL, job_id TEXT NOT NULL REFERENCES speech_jobs(job_id), idempotency_key TEXT NOT NULL,
 old_grant_id TEXT NOT NULL REFERENCES audio_processing_grants(grant_id), new_grant_id TEXT NOT NULL REFERENCES audio_processing_grants(grant_id),
 event_id TEXT NOT NULL UNIQUE, generation BIGINT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(owner_user_id,job_id,idempotency_key), UNIQUE(old_grant_id)
);
-- Explicit continuation audit does not rewrite stage attempt history or model budgets.
CREATE TABLE audio_authorization_continuations (
 job_id TEXT NOT NULL, stage TEXT NOT NULL, grant_generation BIGINT NOT NULL,
 input_sha256 TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(job_id,stage,grant_generation)
);
ALTER TABLE speech_stage_attempts DROP CONSTRAINT speech_stage_attempts_reason_check;
ALTER TABLE speech_stage_attempts ADD CONSTRAINT speech_stage_attempts_reason_check CHECK(reason IN
 ('','completed','recovered','dependency_unavailable','invalid_input','model_failure','timed_out','cancelled','storage_failure','fusion_failure','resource_limit','worker_lost','authorization_failure'));
ALTER TABLE speech_outbox DROP CONSTRAINT speech_outbox_subject_check;
ALTER TABLE speech_outbox ADD CONSTRAINT speech_outbox_subject_check CHECK(subject IN
 ('speech.job.requested.v2','speech.job.resume.v1','speech.transcript.ready.v2','speech.transcript.failed.v2'));
CREATE FUNCTION revoke_cancelled_processing_grants() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.cancel_requested_at IS NOT NULL THEN
  UPDATE audio_processing_grants SET revoked_at=COALESCE(revoked_at,clock_timestamp()) WHERE job_id=NEW.job_id;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER cancel_processing_grants AFTER UPDATE OF cancel_requested_at ON speech_jobs
 FOR EACH ROW EXECUTE FUNCTION revoke_cancelled_processing_grants();
CREATE FUNCTION revoke_deleted_audio_sources() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 UPDATE audio_source_versions SET tombstoned_at=COALESCE(tombstoned_at,clock_timestamp())
  WHERE audio_id=NEW.audio_id AND owner_user_id=NEW.owner_user_id;
 UPDATE audio_processing_grants SET revoked_at=COALESCE(revoked_at,clock_timestamp())
  WHERE audio_id=NEW.audio_id;
 RETURN NEW;
END $$;
CREATE TRIGGER deleted_audio_sources AFTER INSERT ON speech_result_deletions
 FOR EACH ROW EXECUTE FUNCTION revoke_deleted_audio_sources();
