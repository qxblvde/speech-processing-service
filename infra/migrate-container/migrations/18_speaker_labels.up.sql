CREATE TABLE speech_speaker_labels (
    job_id text NOT NULL REFERENCES speech_jobs(job_id) ON DELETE CASCADE,
    speaker_id text NOT NULL,
    participant_id uuid REFERENCES participants(participant_id) ON DELETE CASCADE,
    display_name varchar(80),
    revision bigint GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (job_id, speaker_id),
    CHECK (num_nonnulls(participant_id, display_name) = 1)
);
CREATE INDEX speech_speaker_participant ON speech_speaker_labels(participant_id);
CREATE FUNCTION remove_speech_labels() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM speech_speaker_labels l USING speech_jobs j
    WHERE j.job_id=l.job_id AND j.audio_id=NEW.audio_id AND j.owner_user_id=NEW.owner_user_id;
    RETURN NEW;
END $$;
CREATE TRIGGER remove_speech_labels_on_delete AFTER INSERT ON speech_result_deletions
FOR EACH ROW EXECUTE FUNCTION remove_speech_labels();
