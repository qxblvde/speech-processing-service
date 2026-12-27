package transcript

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

func metadata() domain.Transcript {
	return domain.Transcript{
		SchemaVersion: domain.SchemaVersion, RecordingID: "recording", JobID: "job",
		ProcessingVersion: "merge-test", Access: domain.AccessContext{OwnerUserID: "owner"},
		DurationUS: 10_000_000, Language: ptr("ru"),
		Engines: []domain.EngineVersion{{Role: "asr", Name: "fake", Model: "asr", Revision: "v1"}, {Role: "diarization", Name: "fake", Model: "diar", Revision: "v1"}},
	}
}

func ptr[T any](value T) *T { return &value }

func word(start, end int64, text string) domain.Word {
	return domain.Word{Interval: domain.Interval{StartUS: start, EndUS: end}, Text: text, Language: ptr("ru")}
}

func wordsAndOffsets(text string, tokens []string) ([]domain.Word, []TextOffset) {
	words := make([]domain.Word, 0, len(tokens))
	offsets := make([]TextOffset, 0, len(tokens))
	cursor := 0
	for i, token := range tokens {
		relative := strings.Index(text[cursor:], token)
		if relative < 0 {
			panic("test token is absent from source text")
		}
		startByte := cursor + relative
		endByte := startByte + len(token)
		startUS := int64(i)*1_000_000 + 100_000
		words = append(words, word(startUS, startUS+500_000, token))
		offsets = append(offsets, TextOffset{StartByte: startByte, EndByte: endByte})
		cursor = endByte
	}
	return words, offsets
}

func splitFixture(text string, tokens, speakerIDs []string) Request {
	words, offsets := wordsAndOffsets(text, tokens)
	turns := make([]SpeakerTurn, 0, len(words))
	for i, item := range words {
		turns = append(turns, SpeakerTurn{Interval: item.Interval, RawSpeakerID: speakerIDs[i]})
	}
	return Request{
		Transcript: metadata(),
		ASR: &ASROutput{Segments: []ASRSegment{{
			Interval: domain.Interval{StartUS: 0, EndUS: int64(len(words)) * 1_000_000},
			Text:     text, WordTiming: domain.WordTimingAvailable, Words: words, TextOffsets: offsets,
		}}},
		Diarization: turns,
	}
}

func concatenatedText(segments []domain.Segment) string {
	var result strings.Builder
	for _, segment := range segments {
		result.WriteString(segment.Text)
	}
	return result.String()
}

func TestMergeSplitsOnWordSpeakerChangesAndNumbersByFirstAppearance(t *testing.T) {
	result, err := Merge(Request{Transcript: metadata(), ASR: &ASROutput{Segments: []ASRSegment{{
		Interval: domain.Interval{StartUS: 0, EndUS: 4_000_000}, Text: "привет мир снова", WordTiming: domain.WordTimingAvailable,
		Words:       []domain.Word{word(500_000, 1_000_000, "привет"), word(1_500_000, 2_000_000, "мир"), word(2_500_000, 3_000_000, "снова")},
		TextOffsets: []TextOffset{{0, 12}, {13, 19}, {20, 30}},
	}}}, Diarization: []SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 2_000_000}, RawSpeakerID: "beta"}, {Interval: domain.Interval{StartUS: 2_000_000, EndUS: 4_000_000}, RawSpeakerID: "alpha"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Segments) != 2 || result.Segments[0].SpeakerID != "speaker_1" || result.Segments[1].SpeakerID != "speaker_2" {
		t.Fatalf("unexpected segments: %+v", result.Segments)
	}
	if result.Speakers[0].Label != "Speaker 1" || result.Segments[0].Text != "привет мир " || result.Segments[1].Text != "снова" {
		t.Fatalf("unexpected labels/text: %+v %+v", result.Speakers, result.Segments)
	}
}

func TestMergePreservesEverySourceTextByteAcrossSpeakerSplits(t *testing.T) {
	tests := []struct {
		name       string
		text       string
		tokens     []string
		speakers   []string
		wantGroups []string
	}{
		{name: "hello punctuation", text: "Hello, world!", tokens: []string{"Hello", "world"}, speakers: []string{"a", "b"}, wantGroups: []string{"Hello, ", "world!"}},
		{name: "prefix and suffix", text: "((Hello, world!!))", tokens: []string{"Hello", "world"}, speakers: []string{"a", "b"}, wantGroups: []string{"((Hello, ", "world!!))"}},
		{name: "multiple punctuation marks", text: "Wait... really?! Yes!!!", tokens: []string{"Wait", "really", "Yes"}, speakers: []string{"a", "b", "b"}, wantGroups: []string{"Wait... ", "really?! Yes!!!"}},
		{name: "unicode punctuation and utf8", text: "«Привет» — мир…", tokens: []string{"Привет", "мир"}, speakers: []string{"a", "b"}, wantGroups: []string{"«Привет» — ", "мир…"}},
		{name: "multiple speaker changes", text: "one, two; three!", tokens: []string{"one", "two", "three"}, speakers: []string{"a", "b", "a"}, wantGroups: []string{"one, ", "two; ", "three!"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := Merge(splitFixture(test.text, test.tokens, test.speakers))
			if err != nil {
				t.Fatal(err)
			}
			if got := concatenatedText(result.Segments); got != test.text {
				t.Fatalf("text reconstruction mismatch: got %q want %q", got, test.text)
			}
			if len(result.Segments) != len(test.wantGroups) {
				t.Fatalf("got %d segments, want %d: %+v", len(result.Segments), len(test.wantGroups), result.Segments)
			}
			for i, want := range test.wantGroups {
				if result.Segments[i].Text != want {
					t.Fatalf("segment %d text: got %q want %q", i, result.Segments[i].Text, want)
				}
			}
		})
	}
}

func TestMergeUsesUnknownForUnassignedWordsAndPreservesWordData(t *testing.T) {
	result, err := Merge(Request{Transcript: metadata(), ASR: &ASROutput{Segments: []ASRSegment{{
		Interval: domain.Interval{StartUS: 0, EndUS: 3_000_000}, Text: "тишина слово", WordTiming: domain.WordTimingAvailable,
		Words:       []domain.Word{word(500_000, 800_000, "тишина"), word(2_000_000, 2_500_000, "слово")},
		TextOffsets: []TextOffset{{0, 12}, {13, 23}},
	}}}, Diarization: []SpeakerTurn{{Interval: domain.Interval{StartUS: 1_500_000, EndUS: 3_000_000}, RawSpeakerID: "one"}}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Segments[0].SpeakerID != domain.UnknownSpeaker || result.Segments[1].SpeakerID != "speaker_1" || len(result.Segments[1].Words) != 1 {
		t.Fatalf("unexpected unknown attribution: %+v", result.Segments)
	}
}

func TestMergeNoWordTimestampsUsesSegmentOverlap(t *testing.T) {
	result, err := Merge(Request{Transcript: metadata(), ASR: &ASROutput{Segments: []ASRSegment{{
		Interval: domain.Interval{StartUS: 1_000_000, EndUS: 3_000_000}, Text: "whole segment", WordTiming: domain.WordTimingUnavailable, Words: []domain.Word{},
	}}}, Diarization: []SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 1_500_000}, RawSpeakerID: "first"}, {Interval: domain.Interval{StartUS: 1_500_000, EndUS: 4_000_000}, RawSpeakerID: "second"}}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Segments[0].SpeakerID != "speaker_1" || result.Segments[0].WordTiming != domain.WordTimingUnavailable {
		t.Fatalf("unexpected segment attribution: %+v", result.Segments[0])
	}
}

func TestBestSpeakerOverlapTieBoundaryAndGapRules(t *testing.T) {
	tests := []struct {
		name  string
		span  domain.Interval
		turns []SpeakerTurn
		want  string
	}{
		{
			name: "ambiguous overlap chooses maximum", span: domain.Interval{StartUS: 10, EndUS: 20},
			turns: []SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 14}, RawSpeakerID: "short"}, {Interval: domain.Interval{StartUS: 12, EndUS: 25}, RawSpeakerID: "long"}}, want: "long",
		},
		{
			name: "equal overlap chooses earlier turn", span: domain.Interval{StartUS: 10, EndUS: 20},
			turns: []SpeakerTurn{{Interval: domain.Interval{StartUS: 15, EndUS: 25}, RawSpeakerID: "later"}, {Interval: domain.Interval{StartUS: 0, EndUS: 15}, RawSpeakerID: "earlier"}}, want: "earlier",
		},
		{
			name: "equal start chooses lexical raw id", span: domain.Interval{StartUS: 10, EndUS: 20},
			turns: []SpeakerTurn{{Interval: domain.Interval{StartUS: 5, EndUS: 25}, RawSpeakerID: "z"}, {Interval: domain.Interval{StartUS: 5, EndUS: 25}, RawSpeakerID: "a"}}, want: "a",
		},
		{
			name: "exact boundary is half open", span: domain.Interval{StartUS: 10, EndUS: 20},
			turns: []SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 10}, RawSpeakerID: "left"}, {Interval: domain.Interval{StartUS: 10, EndUS: 20}, RawSpeakerID: "right"}}, want: "right",
		},
		{
			name: "gap is unknown", span: domain.Interval{StartUS: 10, EndUS: 20},
			turns: []SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 10}, RawSpeakerID: "left"}}, want: domain.UnknownSpeaker,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := bestSpeaker(test.span, test.turns); got != test.want {
				t.Fatalf("got %q, want %q", got, test.want)
			}
		})
	}
}

func TestMergeCombinedUsesSameNormalization(t *testing.T) {
	result, err := Merge(Request{Transcript: metadata(), Combined: &CombinedOutput{Segments: []CombinedSegment{{
		ASRSegment: ASRSegment{Interval: domain.Interval{StartUS: 0, EndUS: 1_000_000}, Text: "hello", WordTiming: domain.WordTimingUnavailable, Words: []domain.Word{}}, RawSpeakerID: "raw-a",
	}}}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Segments[0].SpeakerID != "speaker_1" || result.Speakers[0].ID != "speaker_1" {
		t.Fatalf("unexpected combined result: %+v %+v", result.Segments, result.Speakers)
	}
}

func TestMergeCombinedAndSeparatedInputsAreEquivalent(t *testing.T) {
	segments := []ASRSegment{
		{Interval: domain.Interval{StartUS: 0, EndUS: 1_000_000}, Text: "hello", WordTiming: domain.WordTimingUnavailable, Words: []domain.Word{}},
		{Interval: domain.Interval{StartUS: 1_000_000, EndUS: 2_000_000}, Text: "world", WordTiming: domain.WordTimingUnavailable, Words: []domain.Word{}},
	}
	separated, err := Merge(Request{
		Transcript: metadata(), ASR: &ASROutput{Segments: segments},
		Diarization: []SpeakerTurn{
			{Interval: domain.Interval{StartUS: 0, EndUS: 1_000_000}, RawSpeakerID: "left"},
			{Interval: domain.Interval{StartUS: 1_000_000, EndUS: 2_000_000}, RawSpeakerID: "right"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	combined, err := Merge(Request{
		Transcript: metadata(),
		Combined: &CombinedOutput{Segments: []CombinedSegment{
			{ASRSegment: segments[0], RawSpeakerID: "left"},
			{ASRSegment: segments[1], RawSpeakerID: "right"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(separated, combined) {
		t.Fatalf("separated and combined results differ:\nseparated=%+v\ncombined=%+v", separated, combined)
	}
}

func TestMergeSpeakerLabelsAreInvariantToRawLabelPermutation(t *testing.T) {
	first, err := Merge(splitFixture("one two", []string{"one", "two"}, []string{"raw-a", "raw-b"}))
	if err != nil {
		t.Fatal(err)
	}
	permuted, err := Merge(splitFixture("one two", []string{"one", "two"}, []string{"raw-z", "raw-y"}))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first.Segments, permuted.Segments) || !reflect.DeepEqual(first.Speakers, permuted.Speakers) {
		t.Fatalf("canonical labels depend on raw labels:\nfirst=%+v\npermuted=%+v", first, permuted)
	}
}

func TestMergeUsesSourceRelativeTextOffsetsForEveryASRSegment(t *testing.T) {
	result, err := Merge(Request{Transcript: metadata(), ASR: &ASROutput{Segments: []ASRSegment{
		{
			Interval: domain.Interval{StartUS: 0, EndUS: 1_000_000}, Text: "first!", WordTiming: domain.WordTimingAvailable,
			Words: []domain.Word{word(100_000, 500_000, "first")}, TextOffsets: []TextOffset{{StartByte: 0, EndByte: 5}},
		},
		{
			Interval: domain.Interval{StartUS: 2_000_000, EndUS: 3_000_000}, Text: "second?", WordTiming: domain.WordTimingAvailable,
			Words: []domain.Word{word(2_100_000, 2_500_000, "second")}, TextOffsets: []TextOffset{{StartByte: 0, EndByte: 6}},
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Segments) != 2 || result.Segments[0].Text != "first!" || result.Segments[1].Text != "second?" {
		t.Fatalf("source-relative text offsets were not preserved: %+v", result.Segments)
	}
}

func TestMergePreservesAdapterSuppliedRecordingRelativeTimestamps(t *testing.T) {
	// Chunk adapters own conversion to recording-relative timestamps before Merge.
	result, err := Merge(Request{Transcript: metadata(), ASR: &ASROutput{Segments: []ASRSegment{{
		Interval: domain.Interval{StartUS: 5_000_000, EndUS: 7_000_000}, Text: "late chunk", WordTiming: domain.WordTimingAvailable,
		Words: []domain.Word{word(5_100_000, 5_500_000, "late"), word(6_100_000, 6_500_000, "chunk")}, TextOffsets: []TextOffset{{0, 4}, {5, 10}},
	}}}, Diarization: []SpeakerTurn{{Interval: domain.Interval{StartUS: 5_000_000, EndUS: 7_000_000}, RawSpeakerID: "speaker"}}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Segments[0].StartUS != 5_100_000 || result.Segments[0].EndUS != 6_500_000 || result.Segments[0].Words[1].StartUS != 6_100_000 {
		t.Fatalf("recording-relative timestamps changed: %+v", result.Segments[0])
	}
}

func TestMergeRejectsUnorderedOrMismatchedTextOffsetsWithoutPanic(t *testing.T) {
	cases := []ASRSegment{
		{Interval: domain.Interval{StartUS: 0, EndUS: 2_000_000}, Text: "one two", WordTiming: domain.WordTimingAvailable,
			Words: []domain.Word{word(0, 500_000, "one"), word(500_000, 1_000_000, "two")}, TextOffsets: []TextOffset{{4, 7}, {0, 3}}},
		{Interval: domain.Interval{StartUS: 0, EndUS: 2_000_000}, Text: "one two", WordTiming: domain.WordTimingAvailable,
			Words: []domain.Word{word(0, 500_000, "wrong"), word(500_000, 1_000_000, "two")}, TextOffsets: []TextOffset{{0, 3}, {4, 7}}},
	}
	for _, source := range cases {
		_, err := Merge(Request{Transcript: metadata(), ASR: &ASROutput{Segments: []ASRSegment{source}}})
		if !errors.Is(err, ErrInvalidASRSegment) {
			t.Fatalf("want invalid offset error, got %v", err)
		}
	}
}

func TestMergeCombinedDeepCopiesWordsAndSortsEqualSegmentsByRawSpeaker(t *testing.T) {
	confidence := 0.5
	language := "en"
	first := CombinedSegment{ASRSegment: ASRSegment{Interval: domain.Interval{StartUS: 0, EndUS: 1_000_000}, Text: "same", Confidence: &confidence, Language: &language, WordTiming: domain.WordTimingAvailable, Words: []domain.Word{{Interval: domain.Interval{StartUS: 0, EndUS: 500_000}, Text: "same", Confidence: &confidence, Language: &language}}}, RawSpeakerID: "beta"}
	second := first
	second.RawSpeakerID = "alpha"
	result, err := Merge(Request{Transcript: metadata(), Combined: &CombinedOutput{Segments: []CombinedSegment{first, second}}})
	if err != nil || len(result.Segments) != 2 || result.Segments[0].SpeakerID != "speaker_1" {
		t.Fatalf("unexpected sorted combined result: %+v %v", result, err)
	}
	result, err = Merge(Request{Transcript: metadata(), Combined: &CombinedOutput{Segments: []CombinedSegment{second}}})
	if err != nil || result.Segments[0].SpeakerID != "speaker_1" {
		t.Fatalf("unexpected combined result: %+v %v", result, err)
	}
	*result.Segments[0].Words[0].Confidence = 0.9
	if confidence != 0.5 {
		t.Fatal("combined word confidence aliases input")
	}
}

func TestMergeNoSpeechAndRejectsInvalidInput(t *testing.T) {
	result, err := Merge(Request{Transcript: metadata(), ASR: &ASROutput{Segments: nil}})
	if err != nil || result.State != domain.NoSpeech || len(result.Segments) != 0 {
		t.Fatalf("unexpected no speech: %+v %v", result, err)
	}
	_, err = Merge(Request{Transcript: metadata(), ASR: &ASROutput{Segments: []ASRSegment{{Interval: domain.Interval{StartUS: 0, EndUS: 1_000_000}, Text: "x", WordTiming: domain.WordTimingUnavailable, Words: []domain.Word{word(0, 1, "x")}}}}})
	if !errors.Is(err, ErrInvalidASRSegment) {
		t.Fatalf("want invalid ASR error, got %v", err)
	}
	_, err = Merge(Request{Transcript: metadata(), ASR: &ASROutput{}, Combined: &CombinedOutput{}})
	if !errors.Is(err, ErrAmbiguousInput) {
		t.Fatalf("want ambiguous input error, got %v", err)
	}
}

func TestMergeValidatesDiarizationBeforeNoSpeech(t *testing.T) {
	tests := []struct {
		name      string
		turns     []SpeakerTurn
		wantState domain.SpeechState
		wantErr   error
	}{
		{name: "empty ASR and empty diarization", wantState: domain.NoSpeech},
		{name: "empty ASR and valid diarization", turns: []SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 1}, RawSpeakerID: "speaker"}}, wantErr: ErrNoASRSegments},
		{name: "negative turn", turns: []SpeakerTurn{{Interval: domain.Interval{StartUS: -1, EndUS: 1}, RawSpeakerID: "speaker"}}, wantErr: ErrInvalidSpeakerTurn},
		{name: "zero length turn", turns: []SpeakerTurn{{Interval: domain.Interval{StartUS: 1, EndUS: 1}, RawSpeakerID: "speaker"}}, wantErr: ErrInvalidSpeakerTurn},
		{name: "out of bounds turn", turns: []SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 10_000_001}, RawSpeakerID: "speaker"}}, wantErr: ErrInvalidSpeakerTurn},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := Merge(Request{Transcript: metadata(), ASR: &ASROutput{}, Diarization: test.turns})
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("got error %v, want %v", err, test.wantErr)
			}
			if test.wantErr == nil && result.State != test.wantState {
				t.Fatalf("got state %q, want %q", result.State, test.wantState)
			}
		})
	}
}

func FuzzMergeReconstructsUTF8Text(f *testing.F) {
	f.Add("", ", ", "!")
	f.Add("«", "» — ", "…")
	f.Add("((", "...?! ", "))")

	f.Fuzz(func(t *testing.T, prefix, gap, suffix string) {
		if !utf8.ValidString(prefix) || !utf8.ValidString(gap) || !utf8.ValidString(suffix) || len(prefix)+len(gap)+len(suffix) > 4096 {
			t.Skip()
		}
		text := prefix + "alpha" + gap + "beta" + suffix
		alphaStart := len(prefix)
		betaStart := alphaStart + len("alpha") + len(gap)
		result, err := Merge(Request{
			Transcript: metadata(),
			ASR: &ASROutput{Segments: []ASRSegment{{
				Interval: domain.Interval{StartUS: 0, EndUS: 2_000_000}, Text: text, WordTiming: domain.WordTimingAvailable,
				Words:       []domain.Word{word(100_000, 600_000, "alpha"), word(1_100_000, 1_600_000, "beta")},
				TextOffsets: []TextOffset{{StartByte: alphaStart, EndByte: alphaStart + len("alpha")}, {StartByte: betaStart, EndByte: betaStart + len("beta")}},
			}}},
			Diarization: []SpeakerTurn{
				{Interval: domain.Interval{StartUS: 100_000, EndUS: 600_000}, RawSpeakerID: "a"},
				{Interval: domain.Interval{StartUS: 1_100_000, EndUS: 1_600_000}, RawSpeakerID: "b"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := concatenatedText(result.Segments); got != text {
			t.Fatalf("text reconstruction mismatch: got %q want %q", got, text)
		}
	})
}
