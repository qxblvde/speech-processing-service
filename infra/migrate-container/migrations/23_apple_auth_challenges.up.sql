ALTER TABLE apple_revocations ADD COLUMN subject text;
CREATE INDEX apple_revocations_subject_idx ON apple_revocations(subject);
CREATE OR REPLACE FUNCTION enqueue_apple_revocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO apple_revocations(subject,key_id,encrypted_refresh) VALUES (OLD.subject,OLD.key_id,OLD.encrypted_refresh);
 RETURN OLD;
END $$;
CREATE TABLE apple_used_nonces (
 nonce_hash bytea PRIMARY KEY CHECK (octet_length(nonce_hash)=32),
 expires_at timestamptz NOT NULL
);
CREATE INDEX apple_used_nonces_expires_idx ON apple_used_nonces(expires_at);
