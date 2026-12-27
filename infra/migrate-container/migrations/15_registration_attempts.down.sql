-- Restore the legacy schema without reverting any verified status or password.
DROP TRIGGER account_registration_revoke ON account_deletions;
DROP FUNCTION revoke_registration_attempts();
DELETE FROM email_activation_challenges WHERE registration_id IS NOT NULL;
ALTER TABLE email_activation_challenges DROP COLUMN registration_id;
DROP TABLE email_registration_attempts;
ALTER TABLE email_activation_challenges ALTER COLUMN user_id SET NOT NULL;
-- Historical counts under a configurable policy may exceed five. Do not lose
-- them in rollback; the old runtime still enforces its own <=5 verify policy.

-- Restore the names expected by the next up while retaining nonnegative counts
-- that may exceed legacy limits under a configurable policy.
ALTER TABLE email_activation_challenges RENAME CONSTRAINT email_activation_challenges_attempts_nonnegative TO email_activation_challenges_attempts_check;
ALTER TABLE email_activation_outbox RENAME CONSTRAINT email_activation_outbox_attempts_nonnegative TO email_activation_outbox_attempts_check;
