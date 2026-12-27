// Package transcript contains provider-independent timeline fusion.
package transcript

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

var (
	ErrNoASRSegments      = errors.New("speech merge has no ASR segments")
	ErrInvalidASRSegment  = errors.New("speech merge has an invalid ASR segment")
	ErrInvalidSpeakerTurn = errors.New("speech merge has an invalid speaker turn")
	ErrAmbiguousInput     = errors.New("speech merge requires exactly one input form")
	ErrMissingTextOffsets = errors.New("word-level split requires ASR text byte offsets")
)

type ASRSegment struct {
	domain.Interval
	Text        string
	Confidence  *float64
	Language    *string
	WordTiming  domain.WordTiming
	Words       []domain.Word
	TextOffsets []TextOffset
}

type TextOffset struct {
	StartByte int
	EndByte   int
}

type ASROutput struct {
	Segments []ASRSegment
}

type SpeakerTurn struct {
	domain.Interval
	RawSpeakerID string
	Confidence   *float64
}

// CombinedOutput is the normalized output of an engine that performs ASR and
// diarization together. It intentionally uses the same segment shape as the
// split path; fusion only normalizes recording-local speaker IDs.
type CombinedOutput struct {
	Segments []CombinedSegment
}

type CombinedSegment struct {
	ASRSegment
	RawSpeakerID string
}

type Request struct {
	// Transcript supplies recording/job/access/engine metadata. Its segments,
	// speakers and state are replaced by Merge; the input is never mutated.
	Transcript  domain.Transcript
	ASR         *ASROutput
	Diarization []SpeakerTurn
	Combined    *CombinedOutput
}

func Merge(request Request) (domain.Transcript, error) {
	return MergeContext(context.Background(), request)
}

// MergeContext preserves Merge semantics and stops work cooperatively.
func MergeContext(ctx context.Context, request Request) (domain.Transcript, error) {
	if err := ctx.Err(); err != nil {
		return domain.Transcript{}, err
	}
	if (request.ASR == nil) == (request.Combined == nil) {
		return domain.Transcript{}, ErrAmbiguousInput
	}
	result := cloneTranscript(request.Transcript)
	result.Speakers = []domain.Speaker{}
	result.Segments = []domain.Segment{}
	result.State = domain.NoSpeech

	var segments []domain.Segment
	var err error
	if request.Combined != nil {
		segments, err = mergeCombined(ctx, request.Combined.Segments, result.DurationUS)
	} else {
		segments, err = mergeSplit(ctx, request.ASR.Segments, request.Diarization, result.DurationUS)
	}
	if err != nil {
		return domain.Transcript{}, err
	}
	if len(segments) == 0 {
		if err := result.Validate(); err != nil {
			// No-speech has no segments but still needs valid engine metadata.
			return domain.Transcript{}, err
		}
		return result, nil
	}

	result.State = domain.SpeechDetected
	if err := ctx.Err(); err != nil {
		return domain.Transcript{}, err
	}
	result.Segments = normalizeSegments(segments)
	assignSpeakerOrdinals(&result)
	if err := ctx.Err(); err != nil {
		return domain.Transcript{}, err
	}
	if err := result.Validate(); err != nil {
		return domain.Transcript{}, fmt.Errorf("validate merged transcript: %w", err)
	}
	return result, nil
}

func mergeSplit(ctx context.Context, asr []ASRSegment, turns []SpeakerTurn, durationUS int64) ([]domain.Segment, error) {
	validatedTurns, err := validateTurns(ctx, turns, durationUS)
	if err != nil {
		return nil, err
	}
	if len(asr) == 0 {
		if len(validatedTurns) != 0 {
			return nil, ErrNoASRSegments
		}
		return nil, nil
	}
	ordered := cloneASRSegments(asr)
	result := make([]domain.Segment, 0, len(ordered))
	for _, source := range ordered {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := validateASR(source, durationUS); err != nil {
			return nil, err
		}
		if source.WordTiming == domain.WordTimingAvailable {
			groups, err := groupWords(ctx, source, validatedTurns)
			if err != nil {
				return nil, err
			}
			result = append(result, groups...)
			continue
		}
		speaker, err := bestSpeakerContext(ctx, source.Interval, validatedTurns)
		if err != nil {
			return nil, err
		}
		result = append(result, domain.Segment{
			Interval: source.Interval, SpeakerID: speaker,
			Text: source.Text, Confidence: cloneFloat(source.Confidence), Language: cloneString(source.Language),
			WordTiming: domain.WordTimingUnavailable, Words: []domain.Word{},
		})
	}
	sort.SliceStable(result, func(i, j int) bool {
		if segmentLess(result[i].Interval, result[i].Text, result[j].Interval, result[j].Text) {
			return true
		}
		if segmentLess(result[j].Interval, result[j].Text, result[i].Interval, result[i].Text) {
			return false
		}
		return result[i].SpeakerID < result[j].SpeakerID
	})
	return result, nil
}

func mergeCombined(ctx context.Context, input []CombinedSegment, durationUS int64) ([]domain.Segment, error) {
	ordered := append([]CombinedSegment(nil), input...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if segmentLess(ordered[i].Interval, ordered[i].Text, ordered[j].Interval, ordered[j].Text) {
			return true
		}
		if segmentLess(ordered[j].Interval, ordered[j].Text, ordered[i].Interval, ordered[i].Text) {
			return false
		}
		return ordered[i].RawSpeakerID < ordered[j].RawSpeakerID
	})
	result := make([]domain.Segment, 0, len(ordered))
	for _, source := range ordered {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := validateASR(source.ASRSegment, durationUS); err != nil {
			return nil, err
		}
		speaker := strings.TrimSpace(source.RawSpeakerID)
		if speaker == "" {
			speaker = domain.UnknownSpeaker
		}
		result = append(result, domain.Segment{
			Interval: source.Interval, SpeakerID: speaker, Text: source.Text,
			Confidence: cloneFloat(source.Confidence), Language: cloneString(source.Language),
			WordTiming: source.WordTiming, Words: cloneWords(source.Words),
		})
	}
	return result, nil
}

func validateASR(source ASRSegment, durationUS int64) error {
	if source.StartUS < 0 || source.EndUS <= source.StartUS || source.EndUS > durationUS || strings.TrimSpace(source.Text) == "" {
		return fmt.Errorf("%w: interval/text", ErrInvalidASRSegment)
	}
	if source.WordTiming != domain.WordTimingAvailable && source.WordTiming != domain.WordTimingUnavailable {
		return fmt.Errorf("%w: unsupported word timing", ErrInvalidASRSegment)
	}
	if source.WordTiming == domain.WordTimingAvailable {
		if len(source.Words) == 0 {
			return fmt.Errorf("%w: available word timing has no words", ErrInvalidASRSegment)
		}
		for i, word := range source.Words {
			if word.StartUS < source.StartUS || word.EndUS <= word.StartUS || word.EndUS > source.EndUS || strings.TrimSpace(word.Text) == "" {
				return fmt.Errorf("%w: word %d", ErrInvalidASRSegment, i)
			}
		}
	} else if len(source.Words) != 0 {
		return fmt.Errorf("%w: unavailable word timing has words", ErrInvalidASRSegment)
	}
	return nil
}

func validateTurns(ctx context.Context, turns []SpeakerTurn, durationUS int64) ([]SpeakerTurn, error) {
	validated := append([]SpeakerTurn(nil), turns...)
	for _, turn := range validated {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if turn.StartUS < 0 || turn.EndUS <= turn.StartUS || turn.EndUS > durationUS {
			return nil, fmt.Errorf("%w: interval", ErrInvalidSpeakerTurn)
		}
	}
	sort.SliceStable(validated, func(i, j int) bool {
		if validated[i].StartUS != validated[j].StartUS {
			return validated[i].StartUS < validated[j].StartUS
		}
		if validated[i].EndUS != validated[j].EndUS {
			return validated[i].EndUS < validated[j].EndUS
		}
		return validated[i].RawSpeakerID < validated[j].RawSpeakerID
	})
	return validated, nil
}

func groupWords(ctx context.Context, source ASRSegment, turns []SpeakerTurn) ([]domain.Segment, error) {
	if len(source.TextOffsets) != len(source.Words) {
		return nil, ErrMissingTextOffsets
	}
	if !utf8.ValidString(source.Text) {
		return nil, fmt.Errorf("%w: source text is not valid UTF-8", ErrInvalidASRSegment)
	}
	speakers := make([]string, len(source.Words))
	previousEnd := 0
	for i, word := range source.Words {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		offset := source.TextOffsets[i]
		if offset.StartByte < previousEnd || offset.EndByte <= offset.StartByte || offset.EndByte > len(source.Text) ||
			!utf8.ValidString(source.Text[offset.StartByte:offset.EndByte]) {
			return nil, fmt.Errorf("%w: invalid word text offset %d", ErrInvalidASRSegment, i)
		}
		wordText := source.Text[offset.StartByte:offset.EndByte]
		if wordText != word.Text {
			return nil, fmt.Errorf("%w: word text offset %d does not match source text", ErrInvalidASRSegment, i)
		}
		previousEnd = offset.EndByte
		speaker, err := bestSpeakerContext(ctx, word.Interval, turns)
		if err != nil {
			return nil, err
		}
		speakers[i] = speaker
	}

	var groups []domain.Segment
	groupStartByte := 0
	for i, word := range source.Words {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		speaker := speakers[i]
		offset := source.TextOffsets[i]
		language := cloneString(word.Language)
		if language == nil {
			language = cloneString(source.Language)
		}
		if len(groups) == 0 || groups[len(groups)-1].SpeakerID != speaker {
			if i == 0 {
				groupStartByte = 0
			} else {
				groupStartByte = offset.StartByte
			}
			groups = append(groups, domain.Segment{
				Interval: word.Interval, SpeakerID: speaker,
				Confidence: cloneFloat(source.Confidence), Language: language,
				WordTiming: domain.WordTimingAvailable, Words: []domain.Word{cloneWord(word)},
			})
		} else {
			group := &groups[len(groups)-1]
			group.EndUS = word.EndUS
			if !sameString(group.Language, language) {
				group.Language = nil
			}
			group.Words = append(group.Words, cloneWord(word))
		}

		if i == len(source.Words)-1 || speakers[i+1] != speaker {
			groupEndByte := len(source.Text)
			if i < len(source.Words)-1 {
				// Inter-word bytes belong to the preceding speaker group.
				groupEndByte = source.TextOffsets[i+1].StartByte
			}
			groups[len(groups)-1].Text = source.Text[groupStartByte:groupEndByte]
		}
	}
	return groups, nil
}

func bestSpeaker(span domain.Interval, turns []SpeakerTurn) string {
	speaker, _ := bestSpeakerContext(context.Background(), span, turns)
	return speaker
}
func bestSpeakerContext(ctx context.Context, span domain.Interval, turns []SpeakerTurn) (string, error) {
	bestID := domain.UnknownSpeaker
	var bestOverlap int64
	var bestStart int64
	hasBest := false
	for i, turn := range turns {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return "", err
			}
		}
		overlap := min(span.EndUS, turn.EndUS) - max(span.StartUS, turn.StartUS)
		if overlap <= 0 {
			continue
		}
		id := strings.TrimSpace(turn.RawSpeakerID)
		if id == "" {
			id = domain.UnknownSpeaker
		}
		if !hasBest || overlap > bestOverlap || (overlap == bestOverlap && (turn.StartUS < bestStart || (turn.StartUS == bestStart && id < bestID))) {
			bestID, bestOverlap, bestStart = id, overlap, turn.StartUS
			hasBest = true
		}
	}
	return bestID, nil
}

func normalizeSegments(segments []domain.Segment) []domain.Segment {
	result := make([]domain.Segment, 0, len(segments))
	for _, segment := range segments {
		segment.Words = cloneWords(segment.Words)
		result = append(result, segment)
	}
	return result
}

func assignSpeakerOrdinals(transcript *domain.Transcript) {
	ids := make(map[string]struct{})
	for _, segment := range transcript.Segments {
		if segment.SpeakerID != domain.UnknownSpeaker {
			ids[segment.SpeakerID] = struct{}{}
		}
	}
	ordered := make([]string, 0, len(ids))
	seen := make(map[string]struct{})
	for _, segment := range transcript.Segments {
		if segment.SpeakerID != domain.UnknownSpeaker {
			if _, ok := seen[segment.SpeakerID]; !ok {
				seen[segment.SpeakerID] = struct{}{}
				ordered = append(ordered, segment.SpeakerID)
			}
		}
	}
	labels := make(map[string]string, len(ordered))
	for i, raw := range ordered {
		labels[raw] = fmt.Sprintf("speaker_%d", i+1)
		transcript.Speakers = append(transcript.Speakers, domain.Speaker{ID: fmt.Sprintf("speaker_%d", i+1), Label: fmt.Sprintf("Speaker %d", i+1)})
	}
	for i := range transcript.Segments {
		if label, ok := labels[transcript.Segments[i].SpeakerID]; ok {
			transcript.Segments[i].SpeakerID = label
		}
	}
}

func cloneWord(word domain.Word) domain.Word {
	word.Confidence = cloneFloat(word.Confidence)
	word.Language = cloneString(word.Language)
	return word
}

func cloneWords(words []domain.Word) []domain.Word {
	if words == nil {
		return []domain.Word{}
	}
	cloned := make([]domain.Word, len(words))
	for i, word := range words {
		cloned[i] = cloneWord(word)
	}
	return cloned
}

func cloneASRSegments(input []ASRSegment) []ASRSegment {
	result := make([]ASRSegment, len(input))
	for i, segment := range input {
		result[i] = segment
		result[i].Confidence = cloneFloat(segment.Confidence)
		result[i].Language = cloneString(segment.Language)
		result[i].Words = cloneWords(segment.Words)
		result[i].TextOffsets = append([]TextOffset(nil), segment.TextOffsets...)
		if len(result[i].TextOffsets) == len(result[i].Words) {
			words := make([]struct {
				word   domain.Word
				offset TextOffset
			}, len(result[i].Words))
			for j := range words {
				words[j].word = result[i].Words[j]
				words[j].offset = result[i].TextOffsets[j]
			}
			sort.SliceStable(words, func(a, b int) bool {
				if words[a].word.StartUS != words[b].word.StartUS {
					return words[a].word.StartUS < words[b].word.StartUS
				}
				if words[a].word.EndUS != words[b].word.EndUS {
					return words[a].word.EndUS < words[b].word.EndUS
				}
				return words[a].word.Text < words[b].word.Text
			})
			for j := range words {
				result[i].Words[j] = words[j].word
				result[i].TextOffsets[j] = words[j].offset
			}
		}
	}
	sort.SliceStable(result, func(i, j int) bool {
		return segmentLess(result[i].Interval, result[i].Text, result[j].Interval, result[j].Text)
	})
	return result
}

func segmentLess(a domain.Interval, aText string, b domain.Interval, bText string) bool {
	if a.StartUS != b.StartUS {
		return a.StartUS < b.StartUS
	}
	if a.EndUS != b.EndUS {
		return a.EndUS < b.EndUS
	}
	return aText < bText
}

func cloneTranscript(input domain.Transcript) domain.Transcript {
	result := input
	result.Access.WorkspaceID = cloneString(input.Access.WorkspaceID)
	result.Language = cloneString(input.Language)
	result.Engines = append([]domain.EngineVersion(nil), input.Engines...)
	result.Speakers = nil
	result.Segments = nil
	return result
}

func cloneString(value *string) *string {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func cloneFloat(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func sameString(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func sameFloat(a, b *float64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func min(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
