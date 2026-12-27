DO $$ BEGIN
 IF EXISTS (SELECT FROM apple_identities) OR EXISTS (SELECT FROM apple_revocations) THEN
  RAISE EXCEPTION 'Apple identities or pending revocations must be migrated before rollback';
 END IF;
END $$;
DROP TABLE apple_identities, apple_revocations;
DROP FUNCTION enqueue_apple_revocation();
