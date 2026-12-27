-- Code must be rolled back first. Deliberately retain email_verified_at and its
-- values: rollback must not erase the distinction between pending and verified.
DROP TRIGGER account_activation_revoke ON account_deletions;
DROP FUNCTION revoke_email_activation();
DROP TABLE email_activation_outbox;
DROP TABLE email_activation_challenges;
DROP TABLE email_activation_limits;
DROP FUNCTION account_access(TEXT);
DROP INDEX users_normalized_email;
-- Reapplying this migration after rollback needs an explicit forward migration;
-- do not silently backfill pending accounts as verified.
