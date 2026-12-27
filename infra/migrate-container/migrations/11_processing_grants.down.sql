-- Destructive downgrade requires stopped workers/readers; never re-enable old readers.
DROP TRIGGER deleted_audio_sources ON speech_result_deletions;
DROP FUNCTION revoke_deleted_audio_sources();
DROP TRIGGER cancel_processing_grants ON speech_jobs;
DROP FUNCTION revoke_cancelled_processing_grants();
DROP TABLE audio_authorization_continuations, audio_grant_resumes, audio_read_attempts, audio_processing_grants, audio_source_versions;
ALTER TABLE speech_jobs DROP COLUMN authorization_failure, DROP COLUMN grant_generation;
-- Keep broadened enum CHECKs: narrowing them could destroy retained audit evidence.
