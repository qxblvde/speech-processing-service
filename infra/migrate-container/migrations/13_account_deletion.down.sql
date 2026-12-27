-- Physical deletion is irreversible; a rollback cannot recreate users or data.
DO $$ BEGIN RAISE EXCEPTION 'account deletion cannot be rolled back; restore an approved backup instead'; END $$;
