-- Explicit V2 upload selection and durable notification delivery. Legacy rows
-- and anonymous state constraints remain valid throughout the rollback window.
CREATE TABLE speech_uploads (
 owner_user_id TEXT NOT NULL,
 idempotency_key TEXT NOT NULL CHECK(length(idempotency_key) BETWEEN 1 AND 128),
 input_sha256 TEXT NOT NULL,
 workspace_id TEXT,
 audio_id UUID NOT NULL UNIQUE,
 session_id UUID UNIQUE REFERENCES anonymous_sessions(session_id),
 job_id TEXT NOT NULL UNIQUE REFERENCES speech_jobs(job_id),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(owner_user_id,idempotency_key)
);
CREATE TABLE notification_inbox (
 event_id TEXT PRIMARY KEY,
 event_key TEXT NOT NULL UNIQUE,
 pipeline TEXT NOT NULL CHECK(pipeline IN ('v2','legacy')),
 payload_sha256 TEXT NOT NULL,
 payload BYTEA NOT NULL CHECK(octet_length(payload) BETWEEN 1 AND 65536),
 owner_user_id TEXT NOT NULL,
 workspace_id TEXT,
 audio_id TEXT NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','resolved','failed')),
 owner_resolved BOOLEAN NOT NULL DEFAULT FALSE,
 workspace_resolved BOOLEAN NOT NULL DEFAULT FALSE,
 owner_attempts INTEGER NOT NULL DEFAULT 0 CHECK(owner_attempts BETWEEN 0 AND 3),
 workspace_attempts INTEGER NOT NULL DEFAULT 0 CHECK(workspace_attempts BETWEEN 0 AND 3),
 next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE notification_deliveries (
 event_id TEXT NOT NULL REFERENCES notification_inbox(event_id),
 recipient TEXT NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','sending','sent','failed','uncertain')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 3),
 reason TEXT NOT NULL DEFAULT '',
 next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 started_at TIMESTAMPTZ,
 finished_at TIMESTAMPTZ,
 PRIMARY KEY(event_id,recipient)
);
CREATE INDEX notification_pending ON notification_deliveries(next_attempt_at) WHERE state='pending';
CREATE TABLE notification_dead_letters (
 payload_sha256 TEXT PRIMARY KEY,
 reason TEXT NOT NULL CHECK(reason IN ('malformed','conflict')),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Capture starts explicitly when the durable notification process first starts.
-- Never scan historical done rows: they may already have generated legacy mail.
CREATE TABLE notification_legacy_activation (
 singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK(singleton),
 activated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE notification_legacy_outbox (
 audio_id UUID PRIMARY KEY,
 payload BYTEA NOT NULL CHECK(octet_length(payload) BETWEEN 1 AND 65536),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 recovered_at TIMESTAMPTZ
);
CREATE INDEX notification_legacy_unrecovered ON notification_legacy_outbox(created_at) WHERE recovered_at IS NULL;

-- The legacy publisher uses Core NATS. Persist the intent with results' done
-- transaction instead, so rejection/expiry/crash before inbox cannot lose mail.
CREATE FUNCTION capture_legacy_notification() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.status IS DISTINCT FROM 'done' THEN RETURN NEW; END IF;
 IF TG_OP = 'UPDATE' THEN
  IF OLD.status = 'done' THEN RETURN NEW; END IF;
 END IF;
 IF NOT EXISTS(SELECT 1 FROM notification_legacy_activation WHERE singleton)
    OR EXISTS(SELECT 1 FROM speech_jobs WHERE audio_id=NEW.audio_id::text) THEN
  RETURN NEW;
 END IF;
 INSERT INTO notification_legacy_outbox(audio_id,payload)
 VALUES(NEW.audio_id,convert_to(json_build_object(
  'audioId',NEW.audio_id::text,'workspaceId',NEW.workspace_id::text,
  'uploadUserId',NEW.upload_user_id::text,'summaryUrl','',
  'transcriptUrl','')::text,'UTF8'))
 ON CONFLICT DO NOTHING;
 RETURN NEW;
END;
$$;
CREATE TRIGGER capture_legacy_notification AFTER INSERT OR UPDATE OF status ON results
 FOR EACH ROW EXECUTE FUNCTION capture_legacy_notification();
