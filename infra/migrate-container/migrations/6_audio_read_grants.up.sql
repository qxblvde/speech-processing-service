-- TASK-002.08: no backfill from unverified historical events/headers.
CREATE TABLE audio_read_grants (
    audio_id UUID PRIMARY KEY,
    owner_user_id TEXT NOT NULL CHECK (owner_user_id <> ''),
    workspace_id UUID,
    object_key TEXT NOT NULL UNIQUE CHECK (object_key <> ''),
    callers JSONB NOT NULL CHECK (jsonb_typeof(callers) = 'array' AND jsonb_array_length(callers) > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revoked_at TIMESTAMPTZ
);
