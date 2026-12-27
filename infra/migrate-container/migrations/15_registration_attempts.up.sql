-- Keep pending user identities; lifecycle/retry metadata is a separate bounded
-- record so old requests cannot control replacements or alter verified users.
CREATE TABLE email_registration_attempts (
 registration_id TEXT PRIMARY KEY,
 user_id UUID REFERENCES users(user_id) ON DELETE SET NULL,
 email TEXT NOT NULL,
 key_id TEXT NOT NULL,
 token_digest BYTEA NOT NULL,
 request_key TEXT NOT NULL UNIQUE,
 request_digest BYTEA NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','completed','cancelled','expired','superseded')),
 challenge_id TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 expires_at TIMESTAMPTZ NOT NULL,
 start_response BYTEA,
 confirmed_at TIMESTAMPTZ,
 replay_until TIMESTAMPTZ,
 confirmation_receipt BYTEA
);
CREATE UNIQUE INDEX registration_pending_user ON email_registration_attempts(user_id) WHERE state='pending' AND user_id IS NOT NULL;
CREATE INDEX registration_pending_email ON email_registration_attempts(email) WHERE state='pending';
CREATE INDEX registration_expiry ON email_registration_attempts(expires_at) WHERE state='pending';
ALTER TABLE email_activation_challenges ADD COLUMN registration_id TEXT REFERENCES email_registration_attempts(registration_id) ON DELETE CASCADE;
ALTER TABLE email_activation_challenges ALTER COLUMN user_id DROP NOT NULL;
ALTER TABLE email_activation_challenges DROP CONSTRAINT email_activation_challenges_attempts_check;
ALTER TABLE email_activation_challenges ADD CONSTRAINT email_activation_challenges_attempts_nonnegative CHECK(attempts>=0);
ALTER TABLE email_activation_outbox DROP CONSTRAINT email_activation_outbox_attempts_check;
ALTER TABLE email_activation_outbox ADD CONSTRAINT email_activation_outbox_attempts_nonnegative CHECK(attempts>=0);
-- Legacy references have no registration capability. Invalidate them without
-- marking any pending account verified. The client must start registration anew.
UPDATE email_activation_outbox SET state='suppressed',payload=NULL,finished_at=clock_timestamp(),reason='registration_upgrade' WHERE state IN ('pending','sending');
UPDATE email_activation_challenges SET current=false,state=CASE WHEN state='pending' THEN 'superseded' ELSE state END;

CREATE FUNCTION revoke_registration_attempts() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 DELETE FROM email_registration_attempts WHERE user_id::text=NEW.user_id
 OR email=(SELECT lower(btrim(email)) FROM users WHERE user_id::text=NEW.user_id);
 RETURN NEW;
END $$;
CREATE TRIGGER account_registration_revoke AFTER INSERT ON account_deletions
 FOR EACH ROW EXECUTE FUNCTION revoke_registration_attempts();
