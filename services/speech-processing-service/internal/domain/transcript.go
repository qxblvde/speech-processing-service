// Package domain retains the application names for the shared canonical contract.
package domain

import speech "github.com/DictAI/Microservices/contracts/speech"

const (
	SchemaVersion         = speech.SchemaVersion
	UnknownSpeaker        = speech.UnknownSpeaker
	MaxTimeUS             = speech.MaxTimeUS
	SpeechDetected        = speech.SpeechDetected
	NoSpeech              = speech.NoSpeech
	WordTimingAvailable   = speech.WordTimingAvailable
	WordTimingUnavailable = speech.WordTimingUnavailable
)

type Interval = speech.Interval
type SpeechState = speech.SpeechState
type WordTiming = speech.WordTiming
type AccessContext = speech.AccessContext
type Speaker = speech.Speaker
type EngineVersion = speech.EngineVersion
type Word = speech.Word
type Segment = speech.Segment
type Transcript = speech.Transcript
type ValidationError = speech.ValidationError
