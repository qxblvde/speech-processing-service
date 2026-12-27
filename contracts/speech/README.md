# Canonical transcript v1

TASK-002.05 defines a new artifact, not an HTTP/NATS deployment change. Existing
contracts and consumers remain unchanged. Delivery envelopes, artifact refs and
boundary schema validation belong to TASK-002.06; fusion/renumbering is TASK-002.11.

The Go model lives in `services/speech-processing-service/internal/domain`.
`transcript.schema.json` (JSON Schema 2020-12) enforces structural requirements;
`Transcript.Validate` additionally enforces cross-field/time/order invariants.
Both are necessary at future untrusted input boundaries. Ordinary Go JSON
unmarshalling alone is insufficient: it ignores extra fields and cannot detect
an omitted timestamp whose legitimate value is zero. Neither schema nor domain
validation performs authorization.

Batch completion events are defined separately in
`contracts/nats/speech_transcript_ready_v2.schema.json` and
`speech_transcript_failed_v2.schema.json`. They carry bounded metadata and an
internal artifact reference, not the full transcript or public audio URL. The
compatibility table is in
`docs/ai/research/PLAN-002-speech-events-compatibility.md`.

Blank text and surrounding ID whitespace use the explicit Unicode White_Space
set: U+0009–000D, U+0020, U+0085, U+00A0, U+1680, U+2000–200A, U+2028,
U+2029, U+202F, U+205F, U+3000. Schema spells out this set instead of regex
`\\s`/`\\S`, whose meaning varies between validators. Go uses `strings.TrimSpace`
with the same set. Other control characters are not whitespace under this
rule; rendering adapters must escape text as data.

## Identity and ownership

- `schema_version` is `dictai-transcript/v1`; `processing_version` independently
  identifies the pipeline configuration. Breaking changes create a new schema.
- `recording_id` and `job_id` are opaque nonblank strings, not capability tokens.
- `access.owner_user_id` is required; `access.workspace_id` is a nonblank ID or
  explicit `null`. Anonymous recordings use `null` and remain owner-only under
  server-side authorization. Speakers never control recipients or permissions.
- Known speakers are `speaker_1..speaker_N` with `Speaker 1..Speaker N` labels,
  stored in ordinal order. No names, roles, participant/profile IDs or embeddings
  are permitted as extra fields. Spoken text may naturally mention a name;
  that does not establish speaker identity.
- `UNKNOWN` is reserved for unattributed speech, has no speaker table entry and
  does not consume an ordinal. A recording can contain only UNKNOWN speech.

Ordinals follow earliest segment start on the **whole recording**. For equal
first start times, the future fusion adapter sorts its reconciled, recording-local
cluster keys as UTF-8 bytes (never participant identity), then assigns ordinals.
Those provider keys are discarded. Validation checks canonical IDs/labels and
nondecreasing first occurrence; it cannot recover discarded provider tie keys.
No chunk independently resets or renumbers speakers. A return after a long pause
uses the same recording-local ID. IDs have no meaning across recordings.

## Timeline and text

- All timestamps are **integer microseconds**, offset from the original audio,
  with half-open intervals `[start_us,end_us)`. No epoch, seconds float or local
  chunk offsets. Domain duration is positive and at most `2^53-1` to remain
  exact for JSON consumers. Product limits (currently 2 h/1 GiB) apply at ingestion,
  not as a hardcoded domain limit.
- Segments/words have positive lengths within their parent bounds. Segments are
  ordered lexicographically by `(start_us,end_us,speaker_id,text)`; string
  comparisons use UTF-8 bytes. Exact duplicate segments are invalid. Words within
  one segment are chronological and nonoverlapping. The end of one interval may
  equal the start of the next.
- Different speakers may overlap in separate segments, retaining both text
  streams. A known speaker cannot overlap itself. UNKNOWN turns may overlap
  known/UNKNOWN turns: lack of attribution does not prove they are one speaker.
  There is no last-speaker fallback. Silence has no segment.
- A segment has exactly one speaker; each word inherits it. Split at speaker
  changes. Overlap intervals are derived from concurrent distinct known speaker
  segments, not guessed from chunk boundaries. Reference overlap spans for
  evaluation remain separate from this hypothesis artifact.
- `text` preserves original transcript wording/punctuation. It is not normalized
  for display and is not required to equal a join of words. Metric normalization
  belongs to TASK-002.26, documents are deterministic derivatives of this artifact.
- `word_timing=available` requires a nonempty `words` array. `unavailable` requires
  `[]`; never invent timestamps. An artifact without timed words is valid, but
  cannot establish word-time-dependent SA-WER gates until a verified alignment
  stage supplies them. Engine selection/quality acceptance must account for this.

## Explicit absence and provenance

- `speech_state=no_speech` requires `speakers: []` and `segments: []`; it is a
  successful result, not an error or a blank-text segment. Source validation still
  rejects empty/corrupt files before this artifact is produced.
- All listed JSON fields are required, including nullable fields and arrays.
  `confidence: null` means not supplied. `0` is a real supplied value. A supplied
  confidence must be finite in `[0,1]`; adapters may map a documented probability
  into that range but cannot pretend an arbitrary score is a probability. Scores
  across engines or words/segments are not assumed calibrated/comparable.
- `language` is a nullable syntactic language tag (`ru`, `en-US`, `mul`, `und`,
  etc.). `null` means absent; `mul` may denote mixed audio. Per-segment and word
  tags are independent where reported. A tag is metadata, not a promise that the
  engine supports that language. Domain syntax checks do not validate a registry.
- `engines` contains either one `combined` engine or one `asr` and one
  `diarization` engine. Each records name, model and immutable revision/digest
  (or a versioned API deployment ID). An API that cannot supply a reproducible
  version must be identified as unsuitable for reproducible gates in research;
  no fake revision is permitted. Hardware/precision/config hashes and complete
  experiment provenance belong in the benchmark/job records, not freeform fields.

## Verification

Run from `services/speech-processing-service`:

```sh
go test ./...
go vet ./...
go test -race ./...
```

`examples/` contains synthetic contract fixtures (anonymous, overlap with RU/EN,
UNKNOWN and no-speech), not a quality benchmark. Domain tests load these examples
and exercise invalid artifacts, nullable metadata and recording boundaries.
The module has no third-party or inference dependencies; this task does not add
an executable service, worker, CPU model, job persistence or deployment.

Structural schema tests run in a development-only Python environment:

```sh
python3 -m venv /tmp/dictai-speech-schema-venv
/tmp/dictai-speech-schema-venv/bin/python -m pip install -r contracts/speech/requirements-test.txt
PYTHONDONTWRITEBYTECODE=1 /tmp/dictai-speech-schema-venv/bin/python contracts/speech/test_contract.py -v
```

Run these commands from the repository root. This Python dependency validates
the document shape only; it is not a commitment to a Python inference runtime.
