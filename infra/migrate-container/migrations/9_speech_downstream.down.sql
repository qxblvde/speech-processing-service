DROP TABLE speech_result_deletions;
DROP TABLE speech_downstream_dead_letters;
DROP TABLE speech_summary_outbox;
DROP TABLE speech_summary_chunks;
DROP TABLE speech_summaries;
DROP TABLE speech_results;
DROP TABLE speech_downstream_inbox;
ALTER TABLE speech_jobs DROP COLUMN audio_duration_us;
