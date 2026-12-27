# Local CPU adapters (TASK-002.09/10)

Optional CUDA placement from TASK-002.18 is documented in
[GPU runbook](../../infra/speech-gpu.md). CPU remains the default; CUDA does not
change the adapter/application contracts or authorize production deployment.

Private child process of the Go infrastructure adapter, not a deployed service.
The application consumes `application.ASR` with existing `AudioInput` and
`transcript.ASROutput`; existing `Engine`/composition contracts stay unchanged.
The complete pipeline engine belongs to .12. No job scheduler, new network API,
deployment wiring, decoder fallback or automatic baseline change is provided.

## Runtime and lifecycle

Use CPython 3.12.5 in an isolated environment. `requirements.txt` pins direct
runtime packages to .04 versions. The .04 resolved environment is available in
`../../evaluation/speech/local_cpu_spike/requirements.lock`; it additionally
contains diarization/evaluation dependencies, not required by this ASR runtime.
The implementation reuses the normalization policy and offset approach proven
by .04, with a new bounded per-window decoder; it imports no evaluation tooling.

Provision the already accepted immutable model snapshot out of band. Runtime
verifies the pinned inference file SHA-256 values from `models.json`, versions
and CPU int8 load before emitting ready. Offline mode is mandatory; credentials
are not forwarded. There is no download endpoint or runtime fallback.

Go `Start(ctx)` loads once; `Alive` only indicates a live process, `Ready` requires
successful initialization. One active request, four CPU threads and one native
worker; contention returns `ErrRuntimeBusy`, never an unbounded queue. Supported
requested languages are ru/en; empty means auto, Mixed requests multilingual
decoding. Detected languages are window-level evidence, not per-word labels.
Forced language is returned only as requested language, never as detection;
no-speech has no detected languages. Word probability is the faster-whisper token-derived word probability, not a
calibrated cross-engine score. Segment confidence stays null; per-word/segment
language stays null in auto/mixed mode.

Cancellation terminates the actual process and joins it and the protocol reader.
Readiness becomes false; explicit `Start` is needed to load a replacement after
cancellation/crash. `Close` is terminal and joins active work. Runtime caches and
scratch use a private temporary directory removed after process exit. Prepared
source lifetime remains the caller's `Prepared.Close` responsibility. Protocol
messages contain text only on the private pipe, not logs. SDK stderr is discarded.
Errors exposed to the application contain stable codes, not provider text.

## Audio/time policy

RIFF/WAV only: PCM8 unsigned, PCM16/24/32 signed and IEEE float32/64, little endian,
1–8 channels, 8–192 kHz, at most two hours. WAV tag determines encoding. Invalid
samples (NaN/Inf/outside [-1,1]), metadata mismatch, truncation and invalid chunks
fail closed. Equal-channel mean may cancel anti-phase stereo; no energy-based
channel selection is invented. Polyphase Kaiser(5) resampling saturates filter
overshoot into [-1,1], returns contiguous mono 16k float32 and preserves origin.

Only the ADR 15min / 30s manifest is accepted; generate it with .08 Normalizer
configured accordingly. Decoder reads at most 65,536 interleaved frames per
block, then allocates one float64 mono window capped at 48 million source frames
(384 MB before resampling/model allocations). High-rate windows over this cap
are explicitly rejected; this is not a promise to support every rate/channel
combination for every duration. Source audio is never loaded whole. No converted
audio is written to disk. RIFF size bounds the encoded file to <4 GiB.

Overlap ownership uses half-open midpoint intervals, per timed word. Retained
text is a contiguous slice of unchanged UTF-8 source bytes, with adjusted byte
offsets; punctuation/whitespace are not rebuilt from words. Timestamps are shifted
to recording microseconds; frame rounding is under one source sample. Model
segment timestamps outside window bounds and nonfinite word timestamps or invalid
word probabilities are rejected. Missing, zero-duration, overlapping,
out-of-segment or text-mismatched word alignment retains the unchanged segment
text/interval as `word_timing=unavailable`, with empty words/offsets. No word times
are fabricated and no transcript text is logged. Such segments receive existing
segment-level speaker attribution in Merge rather than word-level attribution.
Untimed segments wholly outside their window ownership interval are omitted;
those wholly inside are retained. An untimed segment crossing an ownership
boundary is rejected: it cannot be split safely without alignment. Consistent boundary predictions
are deduplicated deterministically; inconsistent ASR predictions across windows
remain a quality risk requiring real-data boundary evaluation in .26.

## Checks

The focused alignment/ownership regression suite needs only Python's standard
library (its audio import is isolated; it does not test native WAV decoding):

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s services/speech-runtime/tests -p test_asr_alignment.py -v
```

From repository root, using the already provisioned .04 isolated environment:

```sh
PYTHONDONTWRITEBYTECODE=1 /tmp/dictai-task00204-venv/bin/python -m unittest discover -s services/speech-runtime/tests -v
```

From `services/speech-processing-service`:

```sh
go test -count=1 ./internal/infrastructure/engine
DICTAI_REAL_ASR=1 DICTAI_ASR_PYTHON=/tmp/dictai-task00204-venv/bin/python DICTAI_ASR_MODEL=/tmp/dictai-task00204-models/asr DICTAI_ASR_FIXTURES=/tmp/dictai-task00204-fixtures DICTAI_ASR_OUTPUT=/tmp/dictai-task00209-real-asr.json go test -count=1 -v ./internal/infrastructure/engine -run '^TestASRRealModels$'
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
```

Regenerate the diagnostic evidence table from repository root:

```sh
/tmp/dictai-task00204-venv/bin/python services/speech-runtime/tests/measure_asr.py /tmp/dictai-task00209-real-asr.json /tmp/dictai-task00204-fixtures
```

Ordinary tests do not load models. Opt-in test runs RU/EN/mixed/silence through
real Merge and canonical validation and cancels a subsequent call only after
entry into `WhisperModel.encode`/CTranslate2. Reported RSS is Python worker
lifetime high-water RSS, not per-job incremental or total Go+Python RSS. No
Linux target-envelope or real-corpus WER gates are asserted. See evidence in
`../../docs/ai/research/PLAN-002-cpu-adapters.md`.

## Community-1 diarization

`NewDiarizer(Config)` implements the additive provider-independent
`application.Diarization` port using the same private supervised runtime.
`--kind diarization` loads Community-1 revision
3533c8cf8e369892e6b79ff1bf80f7b0286a54ee, pyannote.audio4.0.7/Torch2.11.0,
CPU4/intra +1/interop threads, evaluation mode, telemetry disabled and verified
local weights only. ASR and diarization have separate process lifetimes; no
combined orchestration or deployment scheduler is implemented.

The pipeline receives the whole normalized recording once, retaining regular
overlap turns and recording-global raw IDs. ASR window partitions are ignored.
No speaker/profile lookup or artificial count/label correction. Partial frame-grid
overhang is intersected with recording support; invalid/nonfinite/wholly outside
turns fail closed. UNKNOWN is assigned by Merge to uncovered ASR words, not by
inventing a speaker turn. Empty annotation is explicit no_speech.

Production port supports auto count only. There is no trusted job-count input
in the current AudioInput contract: arbitrary hints, including `trusted:true`,
are rejected before inference. No reference-derived or forced minimum count.
This deliberately provides no unauthenticated hint entry point; supporting
trusted count hints requires an actual verified job-input producer, which is
not implemented by these adapter tasks. Diagnostic metrics consume references
after inference, never as model inputs.

Input limit: two hours and 120M source frames before downmix/resampling (960MB
main float64 buffer). At16k this admits two hours; high-rate recordings beyond
the frame bound explicitly fail. This is a measured implementation envelope,
not support for two-hour high-rate audio or proof of Linux8GiB gates.

Embedding inference mode is enforced. The pinned pipeline caches segmentation/
embeddings only in training mode, which is disabled and rejected per call.
Intermediate per-recording arrays remain local to pipeline invocation. Returned
centroids are overwritten, output/input references discarded and GC requested
before response. No embeddings enter the protocol, disk, logs or checkpoints.
CPU allocator RSS may remain high after references are freed; physical zeroization
of every temporary allocation is not claimed. Native cancellation destroys and
joins the process, releasing the complete address space.

Real opt-in check from speech-processing-service (after the ASR rerun output):

```sh
DICTAI_REAL_DIARIZATION=1 DICTAI_ASR_PYTHON=/tmp/dictai-task00204-venv/bin/python DICTAI_DIARIZATION_MODEL=/tmp/dictai-task00204-models/diarization DICTAI_ASR_FIXTURES=/tmp/dictai-task00204-fixtures DICTAI_ASR_OUTPUT=/tmp/dictai-task00209-real-asr-rerun.json DICTAI_DIARIZATION_DIAGNOSTICS=/tmp/dictai-task00204-diar-diagnostics-fixtures DICTAI_DIARIZATION_LONG=1 DICTAI_DIARIZATION_OUTPUT=/tmp/dictai-task00210-real-diarization.json go test -count=1 -timeout=45m -v ./internal/infrastructure/engine -run '^TestDiarizationRealModels$'
```

Regenerate annotated diagnostics from repository root (pyannote.metrics4.2.0
in the existing .04 environment):

```sh
PYTHONDONTWRITEBYTECODE=1 /tmp/dictai-task00204-venv/bin/python services/speech-runtime/tests/measure_diarization.py /tmp/dictai-task00210-real-diarization.json /tmp/dictai-task00204-diar-diagnostics-fixtures
```

The two-hour fixture is streamed to disk with32KB buffer and sparse repeated
speech across long gaps. Its time/RSS is decoder+model evidence, not continuous
speech RTF, diarization quality acceptance or service-wide memory evidence.

The opt-in Go test defaults to45m overall context. For a deliberately longer
diagnostic budget set `DICTAI_DIARIZATION_TEST_TIMEOUT=90m` and pass
`go test -timeout=95m` (test-only override, maximum2h). Minute progress messages
report elapsed time/native forward activity, not a completion percentage.
On macOS, prefix the command with `/usr/bin/caffeinate -i env` to prevent idle
system sleep only while the command runs. This does not change inference,
production timeout policy, CPU settings or acceptance/performance gates.
