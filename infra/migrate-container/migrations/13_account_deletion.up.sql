-- Account lifecycle authority. Tombstones retain only random IDs and timestamps,
-- not credentials or email, and must outlive delayed events and old JWTs.
CREATE TABLE account_deletions (
 user_id TEXT PRIMARY KEY,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 completed_at TIMESTAMPTZ
);
-- Needed only while cleanup is pending; erased on finalization.
CREATE TABLE account_deletion_emails (
 user_id TEXT PRIMARY KEY REFERENCES account_deletions(user_id),
 email TEXT NOT NULL
);
-- Committed BEFORE object IO so rolled-back uploads remain attributable.
CREATE TABLE account_upload_objects (
 audio_id TEXT PRIMARY KEY, owner_user_id TEXT NOT NULL, workspace_id TEXT,
 object_key TEXT NOT NULL UNIQUE
);

CREATE FUNCTION account_live(u TEXT) RETURNS BOOLEAN LANGUAGE sql VOLATILE AS $$
 SELECT EXISTS(SELECT 1 FROM users WHERE user_id::text=u)
 AND NOT EXISTS(SELECT 1 FROM account_deletions WHERE user_id=u)
$$;

-- A logical cleanup scope, never a workspace row or altered event payload.
CREATE FUNCTION cleanup_scope(w TEXT,u TEXT) RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$
 SELECT CASE WHEN NULLIF(w,'') IS NOT NULL THEN w
             WHEN NULLIF(u,'') IS NOT NULL THEN 'account:'||u ELSE '' END
$$;
CREATE FUNCTION job_cleanup_scope(j TEXT) RETURNS TEXT LANGUAGE sql STABLE AS $$
 SELECT COALESCE((SELECT cleanup_scope(request->'access'->>'workspace_id',owner_user_id)
 FROM speech_jobs WHERE job_id=j),(SELECT workspace_id FROM workspace_deleted_jobs WHERE job_id=j),'')
$$;

-- Serialize identity changes/new work against deletion intent. Existing work
-- inside another owner's real workspace remains that workspace's content.
CREATE FUNCTION account_write_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE r JSONB; oldr JSONB; u TEXT; address TEXT;
BEGIN
 r:=to_jsonb(NEW);
 IF TG_TABLE_NAME IN ('participants','users') THEN
  address:=lower(r->>'email');
  PERFORM pg_advisory_xact_lock_shared(hashtextextended('account-email:'||address,0));
  IF EXISTS(SELECT 1 FROM account_deletion_emails WHERE lower(email)=address) THEN
   RAISE EXCEPTION 'account deleting' USING ERRCODE='55000';
  END IF;
  IF TG_TABLE_NAME='participants' THEN RETURN NEW; END IF;
 END IF;
 u:=COALESCE(r->>'owner_user_id',r->>'user_id');
 IF TG_TABLE_NAME='account_upload_objects' THEN
  PERFORM pg_advisory_xact_lock_shared(hashtextextended('workspace-object-references',0));
 END IF;
 IF TG_OP='UPDATE' AND TG_TABLE_NAME NOT IN ('users','workspaces') THEN
  oldr:=to_jsonb(OLD);
  IF r->>'owner_user_id' IS NOT DISTINCT FROM oldr->>'owner_user_id' THEN RETURN NEW; END IF;
 END IF;
 IF NULLIF(u,'') IS NOT NULL THEN
  PERFORM pg_advisory_xact_lock_shared(hashtextextended('account-sql:'||u,0));
  IF EXISTS(SELECT 1 FROM account_deletions WHERE user_id=u) THEN
   RAISE EXCEPTION 'account deleting' USING ERRCODE='55000';
  END IF;
 END IF;
 RETURN NEW;
END $$;
DO $$ DECLARE t TEXT; BEGIN
 FOREACH t IN ARRAY ARRAY['users','workspaces','participants','anonymous_sessions',
  'speech_jobs','speech_uploads','audio_read_grants','audio_source_versions','account_upload_objects'] LOOP
  EXECUTE format('CREATE TRIGGER account_write_fence BEFORE INSERT OR UPDATE ON %I FOR EACH ROW EXECUTE FUNCTION account_write_guard()',t);
 END LOOP;
END $$;

-- Replace only scope resolution; retain .46's reference freeze and IO protocol.
CREATE OR REPLACE FUNCTION workspace_write_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE r JSONB; w TEXT; j TEXT; a TEXT;
BEGIN
 r:=to_jsonb(NEW);
 IF TG_TABLE_NAME IN ('results','audio_read_grants','audio_source_versions') THEN
  PERFORM pg_advisory_xact_lock_shared(hashtextextended('workspace-object-references',0));
 END IF;
 w:=COALESCE(NULLIF(r->>'workspace_id',''),NULLIF(r->'request'->'access'->>'workspace_id',''));
 j:=r->>'job_id'; a:=r->>'audio_id';
 IF w IS NULL AND j IS NOT NULL THEN w:=NULLIF(job_cleanup_scope(j),''); END IF;
 IF w IS NULL AND a IS NOT NULL THEN
  SELECT workspace_id INTO w FROM workspace_deleted_audio WHERE audio_id=a;
 END IF;
 IF w IS NULL AND r->>'event_id' IS NOT NULL THEN
  SELECT cleanup_scope(workspace_id,owner_user_id) INTO w FROM notification_inbox WHERE event_id=r->>'event_id';
 END IF;
 IF w IS NULL THEN w:=cleanup_scope(NULL,r->>'owner_user_id'); END IF;
 IF NOT workspace_live(w) THEN RAISE EXCEPTION 'scope deleted' USING ERRCODE='55000'; END IF;
 RETURN NEW;
END $$;

ALTER FUNCTION request_workspace_deletion(TEXT,TEXT) RENAME TO request_workspace_deletion_v12;
CREATE FUNCTION request_workspace_deletion(w TEXT,u TEXT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE done BOOLEAN;
BEGIN
 done:=request_workspace_deletion_v12(w,u);
 IF NOT done THEN
  INSERT INTO workspace_deleted_audio(audio_id,workspace_id)
  SELECT audio_id,w FROM account_upload_objects WHERE workspace_id=w ON CONFLICT DO NOTHING;
  IF EXISTS(SELECT 1 FROM account_upload_objects o JOIN workspace_deleted_audio a USING(audio_id)
   WHERE o.workspace_id=w AND a.workspace_id<>w) THEN
   RAISE EXCEPTION 'ambiguous upload provenance';
  END IF;
 END IF;
 RETURN done;
END $$;

CREATE FUNCTION request_account_deletion(u TEXT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE address TEXT; w TEXT; s TEXT:='account:'||u; done TIMESTAMPTZ;
BEGIN
 PERFORM pg_advisory_xact_lock(hashtextextended('account-sql:'||u,0));
 SELECT completed_at INTO done FROM account_deletions WHERE user_id=u;
 IF FOUND THEN
  UPDATE workspace_cleanup_retries SET next_attempt_at=clock_timestamp()
  WHERE workspace_id IN(SELECT workspace_id FROM workspace_deletions WHERE owner_user_id=u);
  RETURN done IS NOT NULL;
 END IF;
 SELECT email INTO address FROM users WHERE user_id::text=u FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION 'account not found' USING ERRCODE='P0002'; END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended('account-email:'||lower(address),0));
 -- Cancel/revoke before installing the write fence in this transaction.
 FOR w IN SELECT workspace_id::text FROM workspaces WHERE owner_user_id::text=u ORDER BY workspace_id LOOP
  PERFORM request_workspace_deletion(w,u);
 END LOOP;
 UPDATE speech_jobs SET cancel_requested_at=COALESCE(cancel_requested_at,clock_timestamp())
 WHERE owner_user_id=u AND NULLIF(request->'access'->>'workspace_id','') IS NULL;
 UPDATE audio_read_grants SET revoked_at=COALESCE(revoked_at,clock_timestamp())
 WHERE owner_user_id=u AND workspace_id IS NULL;
 UPDATE audio_source_versions SET tombstoned_at=COALESCE(tombstoned_at,clock_timestamp())
 WHERE owner_user_id=u AND NULLIF(workspace_id,'') IS NULL;
 INSERT INTO speech_result_deletions(audio_id,owner_user_id)
 SELECT audio_id,u FROM speech_jobs WHERE owner_user_id=u AND NULLIF(request->'access'->>'workspace_id','') IS NULL
 ON CONFLICT DO NOTHING;
 INSERT INTO account_deletions(user_id)VALUES(u);
 INSERT INTO account_deletion_emails(user_id,email)VALUES(u,address);
 INSERT INTO workspace_deletions(workspace_id,owner_user_id)VALUES(s,u);
 INSERT INTO workspace_deleted_audio(audio_id,workspace_id)
 SELECT DISTINCT audio_id,s FROM (
  SELECT audio_id::text FROM anonymous_sessions WHERE owner_user_id::text=u
  UNION SELECT audio_id FROM speech_jobs WHERE owner_user_id=u AND NULLIF(request->'access'->>'workspace_id','') IS NULL
  UNION SELECT audio_id::text FROM speech_uploads WHERE owner_user_id=u AND NULLIF(workspace_id,'') IS NULL
  UNION SELECT audio_id::text FROM audio_read_grants WHERE owner_user_id=u AND workspace_id IS NULL
  UNION SELECT audio_id FROM audio_source_versions WHERE owner_user_id=u AND NULLIF(workspace_id,'') IS NULL
  UNION SELECT audio_id FROM account_upload_objects o WHERE owner_user_id=u AND NULLIF(workspace_id,'') IS NULL
   AND NOT EXISTS(SELECT 1 FROM speech_jobs j WHERE j.audio_id=o.audio_id AND NULLIF(j.request->'access'->>'workspace_id','') IS NOT NULL)
   AND NOT EXISTS(SELECT 1 FROM audio_read_grants g WHERE g.audio_id::text=o.audio_id AND g.workspace_id IS NOT NULL)
 ) a ON CONFLICT DO NOTHING;
 -- Never reinterpret a shared/foreign identifier as anonymous ownership.
 IF EXISTS(SELECT 1 FROM workspace_deleted_audio a JOIN speech_jobs j USING(audio_id)
  WHERE a.workspace_id=s AND (j.owner_user_id<>u OR NULLIF(j.request->'access'->>'workspace_id','') IS NOT NULL))
 OR EXISTS(SELECT 1 FROM workspace_deleted_audio a JOIN audio_read_grants g ON g.audio_id::text=a.audio_id
  WHERE a.workspace_id=s AND (g.owner_user_id<>u OR g.workspace_id IS NOT NULL))
 OR EXISTS(SELECT 1 FROM workspace_deleted_audio a JOIN audio_source_versions v USING(audio_id)
  WHERE a.workspace_id=s AND (v.owner_user_id<>u OR NULLIF(v.workspace_id,'') IS NOT NULL)) THEN
  RAISE EXCEPTION 'ambiguous account audio provenance';
 END IF;
 INSERT INTO workspace_deleted_jobs(job_id,workspace_id)
 SELECT job_id,s FROM speech_jobs WHERE owner_user_id=u AND NULLIF(request->'access'->>'workspace_id','') IS NULL
 ON CONFLICT DO NOTHING;
 RETURN false;
END $$;

-- Preserve the reviewed .46 implementation; account scopes use the same ACKs,
-- identifier maps and ordered SQL removal without creating real workspaces.
ALTER FUNCTION finish_workspace_deletion(TEXT) RENAME TO finish_workspace_deletion_v12;
CREATE FUNCTION finish_workspace_deletion(w TEXT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE done BOOLEAN;
BEGIN
 done:=finish_workspace_deletion_v12(w);
 IF done THEN
  DELETE FROM account_upload_objects WHERE audio_id IN(SELECT audio_id FROM workspace_deleted_audio WHERE workspace_id=w);
 END IF;
 RETURN done;
END $$;

CREATE FUNCTION finish_account_deletion(u TEXT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE w TEXT; address TEXT;
BEGIN
 PERFORM pg_advisory_xact_lock(hashtextextended('account-sql:'||u,0));
 IF NOT EXISTS(SELECT 1 FROM account_deletions WHERE user_id=u) THEN RETURN false; END IF;
 IF EXISTS(SELECT 1 FROM account_deletions WHERE user_id=u AND completed_at IS NOT NULL) THEN RETURN true; END IF;
 FOR w IN SELECT workspace_id FROM workspace_deletions WHERE owner_user_id=u AND completed_at IS NULL ORDER BY workspace_id LOOP
  IF NOT finish_workspace_deletion(w) THEN RETURN false; END IF;
 END LOOP;
 IF EXISTS(SELECT 1 FROM workspaces WHERE owner_user_id::text=u)
 OR EXISTS(SELECT 1 FROM anonymous_sessions WHERE owner_user_id::text=u)
 OR EXISTS(SELECT 1 FROM account_upload_objects WHERE owner_user_id=u AND object_key LIKE 'anonymous/%') THEN RETURN false; END IF;
 SELECT email INTO address FROM account_deletion_emails WHERE user_id=u;
 DELETE FROM participants WHERE lower(email)=lower(address);
 -- Keep foreign workspace content, remove this account's delivery records only.
 DELETE FROM notification_deliveries WHERE lower(recipient)=lower(address);
 DELETE FROM account_upload_objects WHERE owner_user_id=u;
 DELETE FROM users WHERE user_id::text=u;
 DELETE FROM account_deletion_emails WHERE user_id=u;
 UPDATE account_deletions SET completed_at=clock_timestamp() WHERE user_id=u;
 RETURN true;
END $$;

-- Current DB relationships, never an HTTP recipient snapshot cached across
-- deletion/re-registration. Pending email data is erased only at completion.
CREATE FUNCTION notification_recipient_live(e TEXT,address TEXT) RETURNS BOOLEAN LANGUAGE sql VOLATILE AS $$
 SELECT NOT EXISTS(SELECT 1 FROM account_deletion_emails WHERE lower(email)=lower(address))
 AND EXISTS(SELECT 1 FROM notification_inbox n WHERE n.event_id=e AND (
  EXISTS(SELECT 1 FROM users u WHERE u.user_id::text=n.owner_user_id AND lower(u.email)=lower(address) AND account_live(u.user_id::text))
  OR EXISTS(SELECT 1 FROM participants p WHERE p.workspace_id::text=n.workspace_id AND lower(p.email)=lower(address))
 ))
$$;
CREATE FUNCTION cleanup_account_memberships(u TEXT) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE address TEXT;
BEGIN
 SELECT email INTO address FROM account_deletion_emails WHERE user_id=u;
 IF address IS NULL THEN RETURN; END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended('account-email:'||lower(address),0));
 DELETE FROM participants WHERE lower(email)=lower(address);
 DELETE FROM notification_deliveries WHERE lower(recipient)=lower(address);
END $$;

CREATE FUNCTION account_recipient_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM pg_advisory_xact_lock_shared(hashtextextended('account-email:'||lower(NEW.recipient),0));
 IF NOT notification_recipient_live(NEW.event_id,NEW.recipient) THEN RETURN NULL; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER account_recipient_fence BEFORE INSERT ON notification_deliveries
 FOR EACH ROW EXECUTE FUNCTION account_recipient_guard();
