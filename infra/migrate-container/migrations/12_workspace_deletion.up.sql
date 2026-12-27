-- Durable deletion intent survives retries, worker restarts and event replay.
CREATE TABLE workspace_deletions (
 workspace_id TEXT PRIMARY KEY, owner_user_id TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), completed_at TIMESTAMPTZ,
 audio_done BOOLEAN NOT NULL DEFAULT false, files_done BOOLEAN NOT NULL DEFAULT false,
 broker_done BOOLEAN NOT NULL DEFAULT false, summary_done BOOLEAN NOT NULL DEFAULT false
);
CREATE TABLE workspace_deleted_jobs (job_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspace_deletions(workspace_id));
CREATE TABLE workspace_deleted_audio (audio_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspace_deletions(workspace_id));
CREATE TABLE workspace_artifacts (
 object_name TEXT PRIMARY KEY CHECK(object_name ~ '^[a-f0-9]{64}\.(json|audio)$'),
 workspace_id TEXT NOT NULL, job_id TEXT NOT NULL
);
-- A crash or ambiguous PubAck must not be mistaken for a drained publisher.
CREATE TABLE workspace_publications(publication_id TEXT PRIMARY KEY,event_id TEXT NOT NULL,workspace_id TEXT NOT NULL,started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp());
CREATE TABLE workspace_activities(activity_id TEXT PRIMARY KEY,workspace_id TEXT NOT NULL,started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp());
CREATE TABLE workspace_cleanup_retries(
 workspace_id TEXT NOT NULL REFERENCES workspace_deletions(workspace_id),
 resource TEXT NOT NULL CHECK(resource IN ('audio','files','broker','summary')),
 attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(workspace_id,resource)
);

CREATE FUNCTION workspace_live(w TEXT) RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE AS $$
BEGIN
 IF w IS NULL OR w='' THEN RETURN true; END IF;
 PERFORM pg_advisory_xact_lock_shared(hashtextextended('workspace-sql:'||w,0));
 RETURN NOT EXISTS(SELECT 1 FROM workspace_deletions WHERE workspace_id=w);
END $$;

-- Resolve provenance from durable relationships, never client owner hints.
CREATE FUNCTION workspace_write_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE r JSONB; w TEXT; j TEXT; a TEXT;
BEGIN
 r:=to_jsonb(NEW);
 IF TG_TABLE_NAME IN ('results','audio_read_grants','audio_source_versions') THEN
  PERFORM pg_advisory_xact_lock_shared(hashtextextended('workspace-object-references',0));
 END IF;
 w:=COALESCE(NULLIF(r->>'workspace_id',''),NULLIF(r->'request'->'access'->>'workspace_id',''));
 j:=r->>'job_id'; a:=r->>'audio_id';
 IF w IS NULL AND j IS NOT NULL THEN
  SELECT request->'access'->>'workspace_id' INTO w FROM speech_jobs WHERE job_id=j;
  IF w IS NULL THEN SELECT workspace_id INTO w FROM workspace_deleted_jobs WHERE job_id=j; END IF;
 END IF;
 IF w IS NULL AND a IS NOT NULL THEN
  SELECT workspace_id INTO w FROM workspace_deleted_audio WHERE audio_id=a;
 END IF;
 IF w IS NULL AND r->>'event_id' IS NOT NULL THEN
  SELECT workspace_id INTO w FROM notification_inbox WHERE event_id=r->>'event_id';
 END IF;
 IF NOT workspace_live(w) THEN RAISE EXCEPTION 'workspace deleted' USING ERRCODE='55000'; END IF;
 RETURN NEW;
END $$;
DO $$ DECLARE t TEXT; BEGIN
 FOREACH t IN ARRAY ARRAY['workspaces','participants','meetings','results','audio_read_grants',
 'audio_source_versions','audio_processing_grants','audio_grant_resumes','audio_authorization_continuations',
 'speech_jobs','speech_job_stages','speech_stage_attempts','speech_uploads',
 'speech_inbox','speech_outbox','speech_results','speech_summaries','speech_summary_chunks',
 'speech_summary_outbox','speech_downstream_inbox','notification_inbox','notification_deliveries','workspace_artifacts','workspace_publications','workspace_activities'] LOOP
  EXECUTE format('CREATE TRIGGER workspace_write_fence BEFORE INSERT OR UPDATE ON %I FOR EACH ROW EXECUTE FUNCTION workspace_write_guard()',t);
 END LOOP;
END $$;

CREATE FUNCTION request_workspace_deletion(w TEXT, u TEXT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE own TEXT; done TIMESTAMPTZ; conflicts BOOLEAN;
BEGIN
 PERFORM pg_advisory_xact_lock(hashtextextended('workspace-sql:'||w,0));
 SELECT owner_user_id,completed_at INTO own,done FROM workspace_deletions WHERE workspace_id=w;
 IF FOUND THEN
  IF own<>u THEN RAISE EXCEPTION 'forbidden' USING ERRCODE='42501'; END IF;
  UPDATE workspace_cleanup_retries SET next_attempt_at=clock_timestamp() WHERE workspace_id=w;
  RETURN done IS NOT NULL;
 END IF;
 SELECT owner_user_id::text INTO own FROM workspaces WHERE workspace_id::text=w FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION 'not found' USING ERRCODE='P0002'; END IF;
 IF own<>u THEN RAISE EXCEPTION 'forbidden' USING ERRCODE='42501'; END IF;
 -- Cancel before installing the write fence; grant revoke trigger runs here.
 UPDATE speech_jobs SET cancel_requested_at=COALESCE(cancel_requested_at,clock_timestamp())
 WHERE request->'access'->>'workspace_id'=w;
 UPDATE audio_read_grants SET revoked_at=COALESCE(revoked_at,clock_timestamp()) WHERE workspace_id::text=w;
 UPDATE audio_source_versions SET tombstoned_at=COALESCE(tombstoned_at,clock_timestamp()) WHERE workspace_id=w;
 INSERT INTO speech_result_deletions(audio_id,owner_user_id)
 SELECT audio_id,owner_user_id FROM speech_jobs WHERE request->'access'->>'workspace_id'=w ON CONFLICT DO NOTHING;
 INSERT INTO workspace_deletions(workspace_id,owner_user_id) VALUES(w,u);
 INSERT INTO workspace_deleted_audio(audio_id,workspace_id)
 SELECT DISTINCT audio_id,w FROM (
  SELECT audio_id::text FROM results WHERE workspace_id::text=w UNION
  SELECT audio_id::text FROM meetings WHERE workspace_id::text=w UNION
  SELECT audio_id::text FROM audio_read_grants WHERE workspace_id::text=w UNION
  SELECT audio_id FROM audio_source_versions WHERE workspace_id=w UNION
  SELECT audio_id::text FROM speech_uploads WHERE workspace_id=w UNION
  SELECT audio_id FROM speech_results WHERE workspace_id=w UNION
  SELECT audio_id FROM speech_jobs WHERE request->'access'->>'workspace_id'=w
 ) a;
 -- Cross-workspace identifiers indicate corrupt historical provenance: roll back.
 SELECT EXISTS(SELECT 1 FROM speech_jobs j JOIN workspace_deleted_audio a USING(audio_id)
  WHERE a.workspace_id=w AND NULLIF(j.request->'access'->>'workspace_id','') IS DISTINCT FROM w)
 INTO conflicts;
 IF conflicts THEN RAISE EXCEPTION 'ambiguous workspace provenance'; END IF;
 SELECT EXISTS(SELECT 1 FROM (
  SELECT audio_id::text,workspace_id::text FROM results UNION ALL
  SELECT audio_id::text,workspace_id::text FROM meetings UNION ALL
  SELECT audio_id::text,workspace_id::text FROM audio_read_grants UNION ALL
  SELECT audio_id,workspace_id FROM audio_source_versions UNION ALL
  SELECT audio_id::text,workspace_id FROM speech_uploads UNION ALL
  SELECT audio_id,workspace_id FROM speech_results
 ) r JOIN workspace_deleted_audio a USING(audio_id)
 WHERE a.workspace_id=w AND r.workspace_id IS DISTINCT FROM w) INTO conflicts;
 IF conflicts THEN RAISE EXCEPTION 'ambiguous audio provenance'; END IF;
 INSERT INTO workspace_deleted_jobs(job_id,workspace_id)
 SELECT job_id,w FROM speech_jobs WHERE request->'access'->>'workspace_id'=w OR audio_id IN
 (SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w);
 RETURN false;
END $$;

CREATE FUNCTION finish_workspace_deletion(w TEXT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
 PERFORM pg_advisory_xact_lock(hashtextextended('workspace-sql:'||w,0));
 IF NOT EXISTS(SELECT 1 FROM workspace_deletions WHERE workspace_id=w AND audio_done AND files_done AND broker_done AND summary_done) THEN RETURN false; END IF;
 -- FK order; only identifiers captured before cleanup, never user-supplied keys.
 DELETE FROM notification_dead_letters WHERE payload_sha256 IN(
  SELECT payload_sha256 FROM notification_inbox WHERE workspace_id=w OR audio_id IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w)
  UNION SELECT encode(sha256(payload),'hex') FROM speech_summary_outbox WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w));
 DELETE FROM speech_downstream_dead_letters WHERE payload_sha256 IN(
  SELECT payload_sha256 FROM speech_outbox WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w));
 DELETE FROM notification_deliveries WHERE event_id IN (SELECT event_id FROM notification_inbox WHERE workspace_id=w OR audio_id IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w));
 DELETE FROM notification_inbox WHERE workspace_id=w OR audio_id IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w);
 DELETE FROM notification_legacy_outbox WHERE audio_id::text IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w);
 DELETE FROM audio_read_attempts WHERE grant_id IN(SELECT grant_id FROM audio_processing_grants WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w));
 DELETE FROM audio_grant_resumes WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM audio_authorization_continuations WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM audio_processing_grants WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM audio_source_versions WHERE audio_id IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w);
 DELETE FROM audio_read_grants WHERE audio_id::text IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w);
 DELETE FROM speech_uploads WHERE workspace_id=w OR job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM anonymous_sessions WHERE audio_id::text IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w);
 DELETE FROM speech_summary_chunks WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_summary_outbox WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_summaries WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_results WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_downstream_inbox WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_outbox WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_inbox WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_dead_letters WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_stage_attempts WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_job_stages WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM speech_jobs WHERE job_id IN(SELECT job_id FROM workspace_deleted_jobs WHERE workspace_id=w);
 DELETE FROM results WHERE workspace_id::text=w;
 DELETE FROM workspaces WHERE workspace_id::text=w;
 DELETE FROM workspace_artifacts WHERE workspace_id=w;
 DELETE FROM workspace_cleanup_retries WHERE workspace_id=w;
 DELETE FROM speech_result_deletions WHERE audio_id IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w);
 UPDATE workspace_deletions SET completed_at=COALESCE(completed_at,clock_timestamp()) WHERE workspace_id=w;
 RETURN true;
END $$;
