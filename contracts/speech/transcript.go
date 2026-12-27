// Package domain defines the engine-independent, recording-local speech result.
// It has no dependencies on delivery, storage, authorization or inference SDKs.
package speech

import (
	"fmt"
	"math"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	SchemaVersion  = "dictai-transcript/v1"
	UnknownSpeaker = "UNKNOWN"
	MaxTimeUS      = int64(1<<53 - 1) // exact integer range of JSON consumers
)

// Microseconds are offsets from the original recording, never a chunk or epoch.
// Every interval is half-open [StartUS, EndUS).
type Interval struct {
	StartUS int64 `json:"start_us"`
	EndUS   int64 `json:"end_us"`
}

type SpeechState string

const (
	SpeechDetected SpeechState = "speech"
	NoSpeech       SpeechState = "no_speech"
)

type WordTiming string

const (
	WordTimingAvailable   WordTiming = "available"
	WordTimingUnavailable WordTiming = "unavailable"
)

// AccessContext is not speaker identity. It describes ownership only;
// Validate does not authorize a caller to read or change a result.
type AccessContext struct {
	OwnerUserID string  `json:"owner_user_id"`
	WorkspaceID *string `json:"workspace_id"`
}

type Speaker struct {
	ID    string `json:"speaker_id"`
	Label string `json:"label"`
}

// EngineVersion is reproducibility metadata, never an arbitrary provider payload.
// Revision is an immutable model revision/digest or versioned API deployment ID.
type EngineVersion struct {
	Role     string `json:"role"` // asr, diarization or combined
	Name     string `json:"name"`
	Model    string `json:"model"`
	Revision string `json:"revision"`
}

type Word struct {
	Interval
	Text       string   `json:"text"`
	Confidence *float64 `json:"confidence"`
	Language   *string  `json:"language"`
}

// Segment contains one speaker only. Word speaker identity is inherited from
// the segment; a speaker change splits the segment. Text preserves the original
// transcription, including punctuation; it is not reconstructed from words.
type Segment struct {
	Interval
	SpeakerID  string     `json:"speaker_id"`
	Text       string     `json:"text"`
	Confidence *float64   `json:"confidence"`
	Language   *string    `json:"language"`
	WordTiming WordTiming `json:"word_timing"`
	Words      []Word     `json:"words"`
}

type Transcript struct {
	SchemaVersion     string          `json:"schema_version"`
	RecordingID       string          `json:"recording_id"`
	JobID             string          `json:"job_id"`
	ProcessingVersion string          `json:"processing_version"`
	Access            AccessContext   `json:"access"`
	DurationUS        int64           `json:"duration_us"`
	State             SpeechState     `json:"speech_state"`
	Language          *string         `json:"language"`
	Engines           []EngineVersion `json:"engines"`
	Speakers          []Speaker       `json:"speakers"`
	Segments          []Segment       `json:"segments"`
}

// ValidationError exposes the offending field and invariant, not private text.
type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Reason }

func invalid(field, reason string) error {
	return &ValidationError{Field: field, Reason: reason}
}

// Validate checks a completed canonical artifact without mutating it.
// Zero values are deliberately invalid. HTTP, event and DB boundaries must
// additionally enforce required JSON fields/schema and authorization (TASK-002.06).
func (t Transcript) Validate() error {
	if t.SchemaVersion != SchemaVersion {
		return invalid("schema_version", "unsupported version")
	}
	for _, value := range []struct{ field, value string }{
		{"recording_id", t.RecordingID}, {"job_id", t.JobID},
		{"processing_version", t.ProcessingVersion}, {"access.owner_user_id", t.Access.OwnerUserID},
	} {
		if !nonblank(value.value) {
			return invalid(value.field, "must be nonblank valid UTF-8 without surrounding whitespace")
		}
	}
	if t.Access.WorkspaceID != nil && !nonblank(*t.Access.WorkspaceID) {
		return invalid("access.workspace_id", "must be null or a nonblank ID")
	}
	if t.DurationUS <= 0 || t.DurationUS > MaxTimeUS {
		return invalid("duration_us", "must be positive and JSON-exact")
	}
	if err := language(t.Language, "language"); err != nil {
		return err
	}
	roles := make(map[string]bool)
	for i, engine := range t.Engines {
		field := fmt.Sprintf("engines[%d]", i)
		if engine.Role != "asr" && engine.Role != "diarization" && engine.Role != "combined" {
			return invalid(field+".role", "unsupported role")
		}
		if roles[engine.Role] {
			return invalid(field+".role", "duplicate role")
		}
		roles[engine.Role] = true
		if !nonblank(engine.Name) || !nonblank(engine.Model) || !nonblank(engine.Revision) {
			return invalid(field, "name, model and immutable revision must be nonblank")
		}
	}
	if !(roles["combined"] && len(roles) == 1 || roles["asr"] && roles["diarization"] && len(roles) == 2) {
		return invalid("engines", "require combined or separate asr and diarization provenance")
	}
	if t.Speakers == nil || t.Segments == nil {
		return invalid("speakers/segments", "arrays must be present, including for no_speech")
	}
	if t.State == NoSpeech {
		if len(t.Speakers) != 0 || len(t.Segments) != 0 {
			return invalid("speech_state", "no_speech requires empty speakers and segments")
		}
		return nil
	}
	if t.State != SpeechDetected || len(t.Segments) == 0 {
		return invalid("speech_state", "speech requires at least one segment")
	}
	known := make(map[string]int64, len(t.Speakers))
	lastEnd := make(map[string]int64, len(t.Speakers))
	for i, speaker := range t.Speakers {
		if speaker.ID != fmt.Sprintf("speaker_%d", i+1) || speaker.Label != fmt.Sprintf("Speaker %d", i+1) {
			return invalid(fmt.Sprintf("speakers[%d]", i), "require contiguous speaker_N IDs and Speaker N labels in ordinal order")
		}
		known[speaker.ID] = -1
	}
	for i, segment := range t.Segments {
		field := fmt.Sprintf("segments[%d]", i)
		if err := interval(segment.Interval, 0, t.DurationUS, field); err != nil {
			return err
		}
		if i > 0 && compareSegment(t.Segments[i-1], segment) > 0 {
			return invalid(field, "must be ordered by start, end, speaker ID and text UTF-8 bytes")
		}
		if i > 0 && compareSegment(t.Segments[i-1], segment) == 0 {
			return invalid(field, "duplicate segment")
		}
		if segment.SpeakerID != UnknownSpeaker {
			first, ok := known[segment.SpeakerID]
			if !ok {
				return invalid(field+".speaker_id", "must reference a recording-local speaker or UNKNOWN")
			}
			if first < 0 {
				known[segment.SpeakerID] = segment.StartUS
			}
			if segment.StartUS < lastEnd[segment.SpeakerID] {
				return invalid(field, "a known speaker cannot overlap itself")
			}
			lastEnd[segment.SpeakerID] = segment.EndUS
		}
		if err := content(segment.Text, segment.Confidence, segment.Language, field); err != nil {
			return err
		}
		if segment.Words == nil {
			return invalid(field+".words", "must be an array")
		}
		if segment.WordTiming == WordTimingUnavailable {
			if len(segment.Words) != 0 {
				return invalid(field+".words", "unavailable timing requires empty words")
			}
		} else if segment.WordTiming != WordTimingAvailable || len(segment.Words) == 0 {
			return invalid(field+".word_timing", "available timing requires timed words")
		}
		for j, word := range segment.Words {
			wf := fmt.Sprintf("%s.words[%d]", field, j)
			if err := interval(word.Interval, segment.StartUS, segment.EndUS, wf); err != nil {
				return err
			}
			if j > 0 && word.StartUS < segment.Words[j-1].EndUS {
				return invalid(wf, "words of a segment must be chronological and nonoverlapping")
			}
			if err := content(word.Text, word.Confidence, word.Language, wf); err != nil {
				return err
			}
		}
	}
	var previous int64 = -1
	for _, speaker := range t.Speakers {
		first := known[speaker.ID]
		if first < 0 || first < previous {
			return invalid("speakers", "all speakers must occur and ordinals follow first occurrence")
		}
		previous = first
	}
	return nil
}

func interval(v Interval, lower, upper int64, field string) error {
	if v.StartUS < lower || v.EndUS > upper || v.EndUS <= v.StartUS {
		return invalid(field, "require lower <= start_us < end_us <= upper")
	}
	return nil
}

func nonblank(value string) bool {
	return utf8.ValidString(value) && value != "" && strings.TrimSpace(value) == value
}

var languageTag = regexp.MustCompile(`^[A-Za-z]{2,8}(-[A-Za-z0-9]{1,8})*$`)

func language(value *string, field string) error {
	if value != nil && !languageTag.MatchString(*value) {
		return invalid(field, "must be null or a syntactically valid language tag")
	}
	return nil
}

func content(text string, confidence *float64, lang *string, field string) error {
	if !utf8.ValidString(text) || strings.TrimSpace(text) == "" {
		return invalid(field+".text", "must contain nonblank valid UTF-8 speech")
	}
	if confidence != nil && (math.IsNaN(*confidence) || math.IsInf(*confidence, 0) || *confidence < 0 || *confidence > 1) {
		return invalid(field+".confidence", "must be null or finite in [0,1]")
	}
	return language(lang, field+".language")
}

func compareSegment(a, b Segment) int {
	if a.StartUS != b.StartUS {
		if a.StartUS < b.StartUS {
			return -1
		}
		return 1
	}
	if a.EndUS != b.EndUS {
		if a.EndUS < b.EndUS {
			return -1
		}
		return 1
	}
	if c := strings.Compare(a.SpeakerID, b.SpeakerID); c != 0 {
		return c
	}
	return strings.Compare(a.Text, b.Text)
}
