DROP TRIGGER detach_speaker_membership_on_leave ON workspace_membership;
DROP FUNCTION detach_speaker_membership();
DELETE FROM speech_speaker_labels WHERE membership_id IS NOT NULL;
ALTER TABLE speech_speaker_labels
    DROP CONSTRAINT speaker_label_source,
    DROP COLUMN membership_id,
    ADD CONSTRAINT speech_speaker_labels_check CHECK (num_nonnulls(participant_id, display_name) = 1);
