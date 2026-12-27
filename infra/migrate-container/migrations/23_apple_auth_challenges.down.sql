DO $$ BEGIN
 IF EXISTS (SELECT FROM apple_revocations) THEN
  RAISE EXCEPTION 'Process Apple revocations before removing subject fencing';
 END IF;
END $$;
DROP TABLE apple_used_nonces;
CREATE OR REPLACE FUNCTION enqueue_apple_revocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO apple_revocations(key_id,encrypted_refresh) VALUES (OLD.key_id,OLD.encrypted_refresh);
 RETURN OLD;
END $$;
ALTER TABLE apple_revocations DROP COLUMN subject;
