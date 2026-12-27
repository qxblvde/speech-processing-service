"""Pinned ASR policy; injected model allows contracts without model downloads."""
import math

from audio import InvalidAudio, Wave

MODEL = "dropbox-dash/faster-whisper-large-v3-turbo"
REVISION = "0a363e9161cbc7ed1431c9597a8ceaf0c4f78fcf"
WINDOW_US = 900_000_000
STEP_US = 870_000_000


class InvalidOutput(ValueError):
    pass


class UnsupportedLanguage(ValueError):
    pass


def windows(duration):
    return [{"Index": i, "StartUS": start, "EndUS": min(start + WINDOW_US, duration), "OverlapUS": 30_000_000}
            for i, start in enumerate(range(0, duration, STEP_US))]


def timestamp(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise InvalidOutput("timestamp")
    return round(value * 1_000_000)


def normalize_segment(segment, language, origin, duration):
    if not segment.text.strip():
        raise InvalidOutput("nonempty segment text required")
    text = segment.text.encode("utf-8")
    cursor = 0
    words, offsets = [], []
    start, end = timestamp(segment.start), timestamp(segment.end)
    if not 0 <= start < end <= duration:
        raise InvalidOutput("segment interval")
    previous = start
    aligned = bool(segment.words)
    for word in segment.words or []:
        encoded = word.word.encode("utf-8")
        at = text.find(encoded, cursor)
        ws, we = timestamp(word.start), timestamp(word.end)
        probability = word.probability
        if not encoded.strip() or at < cursor or not previous <= ws < we <= end:
            aligned = False
        if probability is not None and (not math.isfinite(probability) or not 0 <= probability <= 1):
            raise InvalidOutput("word probability")
        previous, cursor = we, at + len(encoded)
        words.append({"start_us": origin + ws, "end_us": origin + we, "text": word.word, "confidence": probability, "language": language})
        offsets.append({"StartByte": at, "EndByte": cursor})
    # Segment text and interval remain usable when the optional word alignment
    # is not. Preserve source bytes; never guess word times or drop a word.
    return {"start_us": origin + start, "end_us": origin + end, "text": segment.text,
            "confidence": None, "language": language,
            "word_timing": "available" if aligned else "unavailable",
            "words": words if aligned else [], "text_offsets": offsets if aligned else []}


def owned_segment(segment, lower, upper):
    """Midpoint ownership; retain unchanged contiguous source bytes, no joining words."""
    if segment["word_timing"] == "unavailable":
        start, end = segment["start_us"], segment["end_us"]
        if end <= lower or start >= upper:
            return None
        if lower <= start and end <= upper:
            return segment
        # Without word alignment, a boundary split would invent timestamps or
        # discard/duplicate text. Keep this case explicit instead of guessing.
        raise InvalidOutput("untimed segment crosses ownership boundary")
    keep = [i for i, word in enumerate(segment["words"])
            if lower <= (word["start_us"] + word["end_us"]) // 2 < upper]
    if not keep:
        return None
    first, last = keep[0], keep[-1]
    if keep != list(range(first, last + 1)):
        raise InvalidOutput("noncontiguous ownership")
    offsets = segment["text_offsets"]
    left = 0 if first == 0 else offsets[first]["StartByte"]
    right = len(segment["text"].encode()) if last == len(offsets)-1 else offsets[last+1]["StartByte"]
    result = dict(segment)
    result["text"] = segment["text"].encode()[left:right].decode()
    result["words"] = segment["words"][first:last+1]
    result["text_offsets"] = [{"StartByte": o["StartByte"]-left, "EndByte": o["EndByte"]-left} for o in offsets[first:last+1]]
    result["start_us"], result["end_us"] = result["words"][0]["start_us"], result["words"][-1]["end_us"]
    return result


def transcribe(model, request):
    language = request.get("language") or None
    mixed = request.get("mixed", False)
    if language not in (None, "ru", "en") or mixed and language:
        raise UnsupportedLanguage()
    audio = request["audio"]
    wave = Wave(audio["Path"])
    if (audio["DurationUS"], audio["SampleRate"], audio["Channels"], audio["BitsPerSample"]) != (wave.duration_us, wave.rate, wave.channels, wave.bits):
        raise InvalidAudio("metadata mismatch")
    manifest = windows(wave.duration_us)
    if audio["Windows"] != manifest:
        raise InvalidAudio("expected ADR 15min/30s manifest")
    result, languages = [], []
    for i, window in enumerate(manifest):
        origin, end = window["StartUS"], window["EndUS"]
        lower = 0 if i == 0 else (manifest[i-1]["EndUS"] + origin) // 2
        upper = wave.duration_us if i == len(manifest)-1 else (end + manifest[i+1]["StartUS"]) // 2
        signal = wave.normalized(origin, end)
        generated, info = model.transcribe(signal, language=language, multilingual=mixed,
            beam_size=5, word_timestamps=True, vad_filter=True,
            vad_parameters={"min_silence_duration_ms": 500}, condition_on_previous_text=False, task="transcribe")
        window_has_speech = False
        for raw in generated:
            normalized = normalize_segment(raw, language, origin, end-origin)
            owned = owned_segment(normalized, lower, upper)
            if owned:
                result.append(owned)
                window_has_speech = True
        # faster-whisper echoes a forced language without detecting it. Auto
        # detection on silence is also not evidence of a spoken language.
        if language is None and window_has_speech and info.language not in languages:
            languages.append(info.language)
        del signal
    return {"event": "result", "state": "speech" if result else "no_speech", "languages": languages, "segments": result}
