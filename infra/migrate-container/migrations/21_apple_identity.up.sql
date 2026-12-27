CREATE TABLE apple_identities (
  subject text PRIMARY KEY,
  user_id uuid UNIQUE NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
  key_id text NOT NULL,
  encrypted_refresh bytea NOT NULL
);
CREATE TABLE apple_revocations (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  key_id text NOT NULL,
  encrypted_refresh bytea NOT NULL,
  next_try timestamptz NOT NULL DEFAULT now()
);
CREATE FUNCTION enqueue_apple_revocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO apple_revocations(key_id,encrypted_refresh) VALUES (OLD.key_id,OLD.encrypted_refresh);
 RETURN OLD;
END $$;
CREATE TRIGGER apple_revoke AFTER DELETE ON apple_identities FOR EACH ROW EXECUTE FUNCTION enqueue_apple_revocation();
