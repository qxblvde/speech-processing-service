-- Indices refer to the immutable, validated canonical transcript for this job.
CREATE TABLE speech_segment_speaker_labels (
    job_id text NOT NULL REFERENCES speech_jobs(job_id) ON DELETE CASCADE,
    segment_index integer NOT NULL CHECK (segment_index >= 0),
    speaker_id text NOT NULL CHECK (speaker_id <> '' AND speaker_id <> 'UNKNOWN'),
    participant_id uuid REFERENCES participants(participant_id) ON DELETE CASCADE,
    membership_id uuid REFERENCES workspace_membership(id) ON DELETE CASCADE,
    display_name varchar(80),
    revision bigint GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (job_id, segment_index),
    CHECK (num_nonnulls(participant_id, membership_id, display_name) = 1)
);
CREATE INDEX speech_segment_speaker ON speech_segment_speaker_labels(job_id, speaker_id);
CREATE INDEX speech_segment_participant ON speech_segment_speaker_labels(participant_id);
CREATE INDEX speech_segment_membership ON speech_segment_speaker_labels(membership_id);

CREATE FUNCTION remove_segment_speaker_labels() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM speech_segment_speaker_labels l USING speech_jobs j
    WHERE j.job_id=l.job_id AND j.audio_id=NEW.audio_id AND j.owner_user_id=NEW.owner_user_id;
    RETURN NEW;
END $$;
CREATE TRIGGER remove_segment_speaker_labels_on_delete AFTER INSERT ON speech_result_deletions
FOR EACH ROW EXECUTE FUNCTION remove_segment_speaker_labels();

CREATE FUNCTION detach_segment_speaker_membership() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM speech_segment_speaker_labels WHERE membership_id = OLD.id;
    RETURN NEW;
END $$;
CREATE TRIGGER detach_segment_speaker_membership_on_leave
AFTER UPDATE OF status, user_id, workspace_id ON workspace_membership
FOR EACH ROW WHEN (NEW.status <> 'accepted' OR OLD.user_id <> NEW.user_id OR OLD.workspace_id <> NEW.workspace_id)
EXECUTE FUNCTION detach_segment_speaker_membership();
