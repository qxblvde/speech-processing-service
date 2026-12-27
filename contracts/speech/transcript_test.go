package speech

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func ptr[T any](v T) *T { return &v }

func validTranscript() Transcript {
	return Transcript{
		SchemaVersion: SchemaVersion, RecordingID: "recording-test", JobID: "job-test",
		ProcessingVersion: "pipeline-v2", Access: AccessContext{OwnerUserID: "owner-test"},
		DurationUS: 10_000_000, State: SpeechDetected, Language: ptr("ru"),
		Engines:  []EngineVersion{{Role: "combined", Name: "fake", Model: "fixture", Revision: "test-v1"}},
		Speakers: []Speaker{{ID: "speaker_1", Label: "Speaker 1"}},
		Segments: []Segment{{Interval: Interval{1_000_000, 2_000_000}, SpeakerID: "speaker_1",
			Text: "Привет!", Language: ptr("ru"), WordTiming: WordTimingAvailable,
			Words: []Word{{Interval: Interval{1_000_000, 2_000_000}, Text: "Привет!", Language: ptr("ru")}}}},
	}
}

func TestTranscriptValidStates(t *testing.T) {
	cases := []struct {
		name   string
		change func(*Transcript)
	}{
		{"anonymous absent confidence", func(*Transcript) {}},
		{"ordinary explicit zero confidence", func(v *Transcript) {
			v.Access.WorkspaceID = ptr("workspace-test")
			v.Segments[0].Confidence = ptr(0.0)
		}},
		{"no speech", func(v *Transcript) {
			v.State = NoSpeech
			v.Speakers = []Speaker{}
			v.Segments = []Segment{}
			v.Language = nil
		}},
		{"unknown only", func(v *Transcript) {
			v.Speakers = []Speaker{}
			v.Segments[0].SpeakerID = UnknownSpeaker
		}},
		{"overlap and multilingual", func(v *Transcript) {
			v.Language = ptr("mul")
			v.Speakers = append(v.Speakers, Speaker{"speaker_2", "Speaker 2"})
			v.Segments = append(v.Segments, Segment{Interval: Interval{1_500_000, 3_000_000},
				SpeakerID: "speaker_2", Text: "Hello", Language: ptr("en-US"),
				WordTiming: WordTimingUnavailable, Words: []Word{}})
		}},
		{"speaker returns after long gap", func(v *Transcript) {
			v.DurationUS = 7_200_000_000
			v.Segments = append(v.Segments, Segment{Interval: Interval{7_199_000_000, 7_200_000_000},
				SpeakerID: "speaker_1", Text: "Конец.", WordTiming: WordTimingUnavailable, Words: []Word{}})
		}},
		{"separate engine provenance", func(v *Transcript) {
			v.Engines = []EngineVersion{{"asr", "fake", "asr-fixture", "v1"}, {"diarization", "fake", "diar-fixture", "v1"}}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := validTranscript()
			tc.change(&v)
			if err := v.Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTranscriptRejectsInvalidArtifacts(t *testing.T) {
	cases := []struct {
		name, field string
		change      func(*Transcript)
	}{
		{"version", "schema_version", func(v *Transcript) { v.SchemaVersion = "v0" }},
		{"owner", "access.owner_user_id", func(v *Transcript) { v.Access.OwnerUserID = "" }},
		{"blank workspace", "access.workspace_id", func(v *Transcript) { v.Access.WorkspaceID = ptr(" ") }},
		{"negative duration", "duration_us", func(v *Transcript) { v.DurationUS = -1 }},
		{"zero duration", "duration_us", func(v *Transcript) { v.DurationUS = 0 }},
		{"inexact json duration", "duration_us", func(v *Transcript) { v.DurationUS = MaxTimeUS + 1 }},
		{"missing revision", "engines[0]", func(v *Transcript) { v.Engines[0].Revision = "" }},
		{"missing diarization provenance", "engines", func(v *Transcript) { v.Engines[0].Role = "asr" }},
		{"duplicate engine", "engines[1].role", func(v *Transcript) { v.Engines = append(v.Engines, v.Engines[0]) }},
		{"negative offset", "segments[0]", func(v *Transcript) { v.Segments[0].StartUS = -1 }},
		{"reversed interval", "segments[0]", func(v *Transcript) { v.Segments[0].EndUS = v.Segments[0].StartUS }},
		{"out of bounds", "segments[0]", func(v *Transcript) { v.Segments[0].EndUS = v.DurationUS + 1 }},
		{"undefined speaker", "segments[0].speaker_id", func(v *Transcript) { v.Segments[0].SpeakerID = "participant-1" }},
		{"real name label", "speakers[0]", func(v *Transcript) { v.Speakers[0].Label = "Alice" }},
		{"gap in speaker ordinals", "speakers[0]", func(v *Transcript) { v.Speakers[0].ID = "speaker_2" }},
		{"unused speaker", "speakers", func(v *Transcript) { v.Speakers = append(v.Speakers, Speaker{"speaker_2", "Speaker 2"}) }},
		{"no speech with words", "speech_state", func(v *Transcript) { v.State = NoSpeech }},
		{"speech without segments", "speech_state", func(v *Transcript) { v.Segments = []Segment{} }},
		{"nil segments", "speakers/segments", func(v *Transcript) { v.Segments = nil }},
		{"word outside segment", "segments[0].words[0]", func(v *Transcript) { v.Segments[0].Words[0].EndUS++ }},
		{"word zero length", "segments[0].words[0]", func(v *Transcript) { v.Segments[0].Words[0].EndUS = v.Segments[0].Words[0].StartUS }},
		{"missing confidence is not NaN", "segments[0].confidence", func(v *Transcript) { v.Segments[0].Confidence = ptr(math.NaN()) }},
		{"infinite confidence", "segments[0].confidence", func(v *Transcript) { v.Segments[0].Confidence = ptr(math.Inf(1)) }},
		{"confidence too high", "segments[0].confidence", func(v *Transcript) { v.Segments[0].Confidence = ptr(1.1) }},
		{"confidence too low", "segments[0].confidence", func(v *Transcript) { v.Segments[0].Confidence = ptr(-0.1) }},
		{"language", "language", func(v *Transcript) { v.Language = ptr("ru/en") }},
		{"invalid utf8", "segments[0].text", func(v *Transcript) { v.Segments[0].Text = string([]byte{0xff}) }},
		{"blank speech", "segments[0].text", func(v *Transcript) { v.Segments[0].Text = " \n" }},
		{"fabricated timing", "segments[0].words", func(v *Transcript) { v.Segments[0].WordTiming = WordTimingUnavailable }},
		{"missing timed words", "segments[0].word_timing", func(v *Transcript) { v.Segments[0].Words = []Word{} }},
		{"nil word array", "segments[0].words", func(v *Transcript) { v.Segments[0].Words = nil }},
		{"duplicate segment", "segments[1]", func(v *Transcript) { v.Segments = append(v.Segments, v.Segments[0]) }},
		{"known speaker overlaps itself", "segments[1]", func(v *Transcript) {
			v.Segments = append(v.Segments, Segment{Interval: Interval{1_500_000, 3_000_000}, SpeakerID: "speaker_1",
				Text: "Ещё", WordTiming: WordTimingUnavailable, Words: []Word{}})
		}},
		{"ordinals not first occurrence", "speakers", func(v *Transcript) {
			v.Speakers = append(v.Speakers, Speaker{"speaker_2", "Speaker 2"})
			v.Segments[0].SpeakerID = "speaker_2"
			v.Segments = append(v.Segments, Segment{Interval: Interval{3_000_000, 4_000_000}, SpeakerID: "speaker_1",
				Text: "Позже", WordTiming: WordTimingUnavailable, Words: []Word{}})
		}},
		{"out of order", "segments[1]", func(v *Transcript) {
			v.Segments = append(v.Segments, v.Segments[0])
			v.Segments[0].StartUS = 2_000_000
			v.Segments[0].EndUS = 3_000_000
			v.Segments[0].Words[0].StartUS = 2_000_000
			v.Segments[0].Words[0].EndUS = 3_000_000
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := validTranscript()
			tc.change(&v)
			err := v.Validate()
			var typed *ValidationError
			if !errors.As(err, &typed) || typed.Field != tc.field {
				t.Fatalf("want field %q, got %v", tc.field, err)
			}
		})
	}
}

func TestUnknownNotRenumberedAndConfidenceNullable(t *testing.T) {
	v := validTranscript()
	v.Segments[0].SpeakerID = UnknownSpeaker
	v.Speakers = []Speaker{}
	if err := v.Validate(); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"confidence":null`) || !strings.Contains(string(encoded), `"workspace_id":null`) {
		t.Fatalf("null semantics lost: %s", encoded)
	}
	v.Segments[0].Confidence = ptr(0.0)
	encoded, err = json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"confidence":0`) {
		t.Fatal("zero confidence lost")
	}
}

func TestExplicitUnicodeWhitespacePolicy(t *testing.T) {
	for _, text := range []string{"\u001c", "\u001d", "\u001e", "\u001f", "\u200b"} {
		v := validTranscript()
		v.RecordingID = text + "id"
		v.Segments[0].Text = text
		if err := v.Validate(); err != nil {
			t.Fatalf("non-whitespace %q: %v", text, err)
		}
	}
	for _, text := range []string{"\u0085", "\u00a0", "\u1680", "\u2001", "\u202f", "\u205f", "\u3000"} {
		v := validTranscript()
		v.Segments[0].Text = text
		if v.Validate() == nil {
			t.Fatalf("blank text %q", text)
		}
		v = validTranscript()
		v.RecordingID = text + "id"
		if v.Validate() == nil {
			t.Fatalf("surrounding ID whitespace %q", text)
		}
	}
}

func TestCanonicalExamples(t *testing.T) {
	paths, err := filepath.Glob("examples/*.json")
	if err != nil || len(paths) < 4 {
		t.Fatalf("expected contract examples, got %v / %v", paths, err)
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var v Transcript
			decoder := json.NewDecoder(strings.NewReader(string(data)))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&v); err != nil {
				t.Fatal(err)
			}
			if err := v.Validate(); err != nil {
				t.Fatal(err)
			}
			if _, err := json.Marshal(v); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func FuzzTranscriptInterval(f *testing.F) {
	f.Add(int64(0), int64(1), int64(1))
	f.Add(int64(-1), int64(5), int64(10))
	f.Fuzz(func(t *testing.T, start, end, duration int64) {
		v := validTranscript()
		v.DurationUS = duration
		v.Segments[0].Interval = Interval{start, end}
		v.Segments[0].Words[0].Interval = Interval{start, end}
		err := v.Validate()
		wantValid := duration > 0 && duration <= MaxTimeUS && start >= 0 && end > start && end <= duration
		if (err == nil) != wantValid {
			t.Fatalf("interval %d/%d/%d: %v", start, end, duration, err)
		}
	})
}
