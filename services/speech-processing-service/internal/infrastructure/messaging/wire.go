package messaging

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"io"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

const (
	Requested   = "speech.job.requested.v2"
	Ready       = "speech.transcript.ready.v2"
	Failed      = "speech.transcript.failed.v2"
	MaxEnvelope = 65536
)

type Request struct {
	Subject    string                `json:"subject"`
	EventID    string                `json:"event_id"`
	Job        app.Job               `json:"job"`
	Delegation *delegation.Reference `json:"delegation,omitempty"`
}

func digest(b []byte) string          { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func EventID(job, kind string) string { return digest([]byte(job + ":" + kind + ":v2")) }
func encode(value any) ([]byte, error) {
	b, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if len(b) == 0 || len(b) > MaxEnvelope {
		return nil, errors.New("speech envelope size limit")
	}
	return b, nil
}
func decodeRequest(b []byte) (Request, error) {
	var r Request
	if len(b) == 0 || len(b) > MaxEnvelope {
		return r, errors.New("invalid envelope size")
	}
	if err := requestShape(json.NewDecoder(bytes.NewReader(b)), ""); err != nil {
		return r, err
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&r); err != nil {
		return r, err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return r, errors.New("trailing envelope")
	}
	if r.Subject != Requested || r.EventID != EventID(r.Job.ID, "request") {
		return r, errors.New("invalid speech envelope identity")
	}
	return r, r.Job.Validate()
}

// Go's JSON decoder otherwise accepts duplicate keys, missing fields and null
// scalar values. Enforce the request schema's required shape before decoding.
func requestShape(d *json.Decoder, path string) error {
	fields := map[string][]string{
		"":            {"subject", "event_id", "job", "delegation"},
		"job":         {"job_id", "audio_id", "processing_version", "access", "trace_id", "causation_id", "engine_revision", "config_revision", "asr_options"},
		"access":      {"owner_user_id", "workspace_id"},
		"asr_options": {"language", "mixed"},
		"delegation":  {"grant_id", "version"},
	}[path]
	open, err := d.Token()
	if err != nil || open != json.Delim('{') {
		return errors.New("invalid request object")
	}
	seen := make(map[string]bool, len(fields))
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok || seen[key] {
			return errors.New("duplicate request field")
		}
		allowed := false
		for _, name := range fields {
			if key == name {
				allowed = true
				break
			}
		}
		if !allowed {
			return errors.New("unknown request field")
		}
		seen[key] = true
		if key == "job" || key == "access" || key == "asr_options" || key == "delegation" {
			if err = requestShape(d, key); err != nil {
				return err
			}
			continue
		}
		value, err := d.Token()
		if err != nil {
			return err
		}
		if key == "mixed" {
			if _, ok = value.(bool); !ok {
				return errors.New("invalid request boolean")
			}
		} else if _, ok = value.(string); !ok && !(key == "workspace_id" && value == nil) {
			return errors.New("invalid request string")
		}
	}
	_, err = d.Token()
	if err != nil {
		return err
	}
	for _, field := range fields {
		if path == "" && field == "delegation" {
			continue
		}
		if !seen[field] {
			return errors.New("missing request fields")
		}
	}
	if len(seen) > len(fields) {
		return errors.New("missing request fields")
	}
	return nil
}

type correlation struct {
	TraceID     string `json:"trace_id"`
	CausationID string `json:"causation_id"`
}
type artifact struct {
	Kind          string `json:"kind"`
	StorageRef    string `json:"storage_ref"`
	SchemaVersion string `json:"schema_version"`
	SHA256        string `json:"sha256"`
	SizeBytes     int64  `json:"size_bytes"`
}
type preview struct {
	State    domain.SpeechState `json:"speech_state"`
	Language *string            `json:"language"`
	Segments int                `json:"segment_count"`
	Speakers int                `json:"speaker_count"`
}
type result struct {
	State    string   `json:"state"`
	Artifact artifact `json:"artifact"`
	Preview  preview  `json:"preview"`
}
type failure struct {
	Code      string `json:"code"`
	Retryable bool   `json:"retryable"`
	Message   string `json:"message"`
}
type event struct {
	Subject     string               `json:"subject"`
	ID          string               `json:"event_id"`
	JobID       string               `json:"job_id"`
	AudioID     string               `json:"audio_id"`
	Version     string               `json:"processing_version"`
	Correlation correlation          `json:"correlation"`
	Access      domain.AccessContext `json:"access"`
	Result      *result              `json:"result,omitempty"`
	Error       *failure             `json:"error,omitempty"`
}

func completionEvent(j app.Job, p app.Processed) (event, error) {
	if err := p.Validate(); err != nil {
		return event{}, err
	}
	e := baseEvent(j, Ready, "ready")
	e.Result = &result{State: "ready", Artifact: artifact{"canonical_transcript", p.Artifact.URI, domain.SchemaVersion, p.Artifact.SHA256, p.Artifact.SizeByte}, Preview: preview{p.SpeechState, p.Language, p.SegmentCount, p.SpeakerCount}}
	return e, nil
}
func baseEvent(j app.Job, subject, kind string) event {
	return event{Subject: subject, ID: EventID(j.ID, kind), JobID: j.ID, AudioID: j.RecordingID, Version: j.ProcessingVersion, Correlation: correlation{j.TraceID, j.CausationID}, Access: j.Access}
}
func failureEvent(j app.Job, stage app.Stage, cause error) event {
	e := baseEvent(j, Failed, "failed")
	code := "processing_failed"
	if errors.Is(cause, context.Canceled) {
		code = "cancelled"
	} else if stage == app.StagePreparation || stage == app.StageInput {
		code = "audio_invalid"
	}
	e.Error = &failure{Code: code, Retryable: false, Message: "speech processing failed at " + string(stage)}
	return e
}
