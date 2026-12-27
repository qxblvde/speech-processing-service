package transcript

import (
	"encoding/json"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

func TestPythonUnalignedPhrasePassesCanonicalMerge(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("Python 3 required for the ASR-to-Merge regression")
	}
	fixture, err := filepath.Abs("../../../../speech-runtime/tests/test_asr_alignment.py")
	if err != nil {
		t.Fatal(err)
	}
	// Execute actual Python normalization with a model-output fixture. Only the
	// audio import is isolated; this scenario does not test native WAV decoding.
	data, err := exec.Command(python, "-B", "-c", `
import json, runpy, sys
fixture = runpy.run_path(sys.argv[1])
raw = fixture["segment"]()
raw.words[0].end = raw.words[0].start
value = fixture["asr"].normalize_segment(raw, None, 0, 2_000_000)
print(json.dumps(value, allow_nan=False))
`, fixture).CombinedOutput()
	if err != nil {
		t.Fatalf("Python normalization failed: %v: %s", err, data)
	}
	var wire struct {
		StartUS    int64             `json:"start_us"`
		EndUS      int64             `json:"end_us"`
		Text       string            `json:"text"`
		WordTiming domain.WordTiming `json:"word_timing"`
		Words      []domain.Word     `json:"words"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	result, err := Merge(Request{
		Transcript: metadata(),
		ASR: &ASROutput{Segments: []ASRSegment{{
			Interval: domain.Interval{StartUS: wire.StartUS, EndUS: wire.EndUS},
			Text:     wire.Text, WordTiming: wire.WordTiming, Words: wire.Words,
		}}},
		Diarization: []SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 2_000_000}, RawSpeakerID: "speaker"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Segments) != 1 {
		t.Fatalf("lost phrase: %+v", result.Segments)
	}
	segment := result.Segments[0]
	if segment.Text != " «Привет», world! " || segment.StartUS != 0 || segment.EndUS != 2_000_000 ||
		segment.WordTiming != domain.WordTimingUnavailable || segment.Words == nil || len(segment.Words) != 0 {
		t.Fatalf("phrase text/timing changed: %+v", segment)
	}
	if err := result.Validate(); err != nil {
		t.Fatal(err)
	}
}
