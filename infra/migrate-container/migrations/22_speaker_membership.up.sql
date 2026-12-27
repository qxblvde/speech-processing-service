ALTER TABLE speech_speaker_labels
    DROP CONSTRAINT speech_speaker_labels_check,
    ADD COLUMN membership_id uuid REFERENCES workspace_membership(id) ON DELETE CASCADE,
    ADD CONSTRAINT speaker_label_source CHECK (num_nonnulls(participant_id, membership_id, display_name) = 1);
CREATE INDEX speech_speaker_membership ON speech_speaker_labels(membership_id);

-- A later invitation may reuse this row. Never restore an old association.
CREATE FUNCTION detach_speaker_membership() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM speech_speaker_labels WHERE membership_id = OLD.id;
    RETURN NEW;
END $$;
CREATE TRIGGER detach_speaker_membership_on_leave
AFTER UPDATE OF status, user_id, workspace_id ON workspace_membership
FOR EACH ROW WHEN (NEW.status <> 'accepted' OR OLD.user_id <> NEW.user_id OR OLD.workspace_id <> NEW.workspace_id)
EXECUTE FUNCTION detach_speaker_membership();
