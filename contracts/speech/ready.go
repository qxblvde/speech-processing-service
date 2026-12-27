package speech

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
)

const MaxArtifactBytes = 50 * 1024 * 1024
const ReadySubject = "speech.transcript.ready.v2"
const SummarySubject = "speech.summary.completed.v2"

type Correlation struct {
	TraceID     string `json:"trace_id"`
	CausationID string `json:"causation_id"`
}
type ArtifactRef struct {
	Kind          string `json:"kind"`
	StorageRef    string `json:"storage_ref"`
	SchemaVersion string `json:"schema_version"`
	SHA256        string `json:"sha256"`
	SizeBytes     int64  `json:"size_bytes"`
}
type Preview struct {
	State    SpeechState `json:"speech_state"`
	Language *string     `json:"language"`
	Segments int         `json:"segment_count"`
	Speakers int         `json:"speaker_count"`
}
type ReadyResult struct {
	State    string      `json:"state"`
	Artifact ArtifactRef `json:"artifact"`
	Preview  Preview     `json:"preview"`
}
type Ready struct {
	Subject     string        `json:"subject"`
	EventID     string        `json:"event_id"`
	JobID       string        `json:"job_id"`
	AudioID     string        `json:"audio_id"`
	Version     string        `json:"processing_version"`
	Correlation Correlation   `json:"correlation"`
	Access      AccessContext `json:"access"`
	Result      ReadyResult   `json:"result"`
}

func Digest(b []byte) string          { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func EventID(job, kind string) string { return Digest([]byte(job + ":" + kind + ":v2")) }

var shaPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)
var refPattern = regexp.MustCompile(`^artifact://[A-Za-z0-9._~/-]+$`)

func (a ArtifactRef) Validate() error {
	if a.Kind != "canonical_transcript" || a.SchemaVersion != SchemaVersion || len(a.StorageRef) > 512 || !refPattern.MatchString(a.StorageRef) || !shaPattern.MatchString(a.SHA256) || a.SizeBytes <= 0 || a.SizeBytes > MaxArtifactBytes {
		return ErrInvalid
	}
	return nil
}
func DecodeReady(data []byte) (Ready, error) {
	var e Ready
	if len(data) > 65536 || DecodeStrict(data, &e) != nil {
		return e, ErrInvalid
	}
	if e.Subject != ReadySubject || e.Result.State != "ready" {
		return e, ErrInvalid
	}
	for _, v := range []string{e.EventID, e.JobID, e.AudioID, e.Version, e.Correlation.TraceID, e.Correlation.CausationID, e.Access.OwnerUserID} {
		if !nonblank(v) || len(v) > 128 {
			return e, ErrInvalid
		}
	}
	if e.Access.WorkspaceID != nil && (!nonblank(*e.Access.WorkspaceID) || len(*e.Access.WorkspaceID) > 128) {
		return e, ErrInvalid
	}
	p := e.Result.Preview
	if p.Segments < 0 || p.Segments > 1000000 || p.Speakers < 0 || p.Speakers > 10000 || language(p.Language, "language") != nil {
		return e, ErrInvalid
	}
	if p.State == NoSpeech {
		if p.Segments != 0 || p.Speakers != 0 {
			return e, ErrInvalid
		}
	} else if p.State != SpeechDetected || p.Segments == 0 {
		return e, ErrInvalid
	}
	return e, e.Result.Artifact.Validate()
}
func (e Ready) Match(t Transcript) error {
	if t.JobID != e.JobID || t.RecordingID != e.AudioID || t.ProcessingVersion != e.Version || t.Access.OwnerUserID != e.Access.OwnerUserID || !sameNullable(t.Access.WorkspaceID, e.Access.WorkspaceID) || !sameNullable(t.Language, e.Result.Preview.Language) || t.State != e.Result.Preview.State || len(t.Segments) != e.Result.Preview.Segments || len(t.Speakers) != e.Result.Preview.Speakers {
		return fmt.Errorf("%w: artifact metadata mismatch", ErrInvalid)
	}
	return nil
}
func sameNullable(a, b *string) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
