-- Existing identities retain access. The default for future users is pending.
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='users' AND column_name='email_verified_at') THEN
  ALTER TABLE users ADD COLUMN email_verified_at TIMESTAMPTZ;
  UPDATE users SET email_verified_at=clock_timestamp();
 END IF;
END $$;
-- Fail rather than merge distinct historical accounts with colliding addresses.
CREATE UNIQUE INDEX users_normalized_email ON users(lower(btrim(email)));

CREATE FUNCTION account_access(u TEXT) RETURNS BOOLEAN LANGUAGE sql VOLATILE AS $$
 SELECT account_live(u) AND EXISTS(
 SELECT 1 FROM users WHERE user_id::text=u AND email_verified_at IS NOT NULL)
$$;

CREATE TABLE email_activation_challenges (
 challenge_id TEXT PRIMARY KEY,
 user_id UUID NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
 email TEXT NOT NULL, key_id TEXT NOT NULL, code_digest BYTEA NOT NULL,
 expires_at TIMESTAMPTZ NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 current BOOLEAN NOT NULL DEFAULT true,
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 5),
 state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','used','superseded'))
);
CREATE UNIQUE INDEX email_activation_current ON email_activation_challenges(user_id) WHERE current;
CREATE TABLE email_activation_outbox (
 challenge_id TEXT PRIMARY KEY REFERENCES email_activation_challenges(challenge_id) ON DELETE CASCADE,
 payload BYTEA,
 state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','sending','sent','failed','uncertain','suppressed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 3),
 next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 finished_at TIMESTAMPTZ,
 reason TEXT NOT NULL DEFAULT ''
);
CREATE INDEX email_activation_due ON email_activation_outbox(next_attempt_at) WHERE state IN ('pending','sending');
-- Subjects are SHA-256 digests, never plaintext email/IP; fixed windows are
-- enforced by the database and survive process restarts and multiple instances.
CREATE TABLE email_activation_limits (
 subject TEXT PRIMARY KEY, hits INTEGER NOT NULL,
 expires_at TIMESTAMPTZ NOT NULL
);
CREATE FUNCTION revoke_email_activation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 DELETE FROM email_activation_challenges WHERE user_id::text=NEW.user_id;
 RETURN NEW;
END $$;
CREATE TRIGGER account_activation_revoke AFTER INSERT ON account_deletions
 FOR EACH ROW EXECUTE FUNCTION revoke_email_activation();
