-- Rolling back deletion fences would allow replay to restore removed data.
DO $$ BEGIN RAISE EXCEPTION 'workspace deletion is irreversible; restore a consistent backup for rollback'; END $$;
