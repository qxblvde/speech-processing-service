"""Full-recording Community-1. No reference/identity/embedding serialization."""
import gc
import math

from asr import InvalidOutput
from audio import InvalidAudio, Wave

REVISION="3533c8cf8e369892e6b79ff1bf80f7b0286a54ee"


def diarize(pipeline, request):
    # No trusted job-count input exists yet. Reject all out-of-contract knobs;
    # a diagnostic/reference-derived request must never influence production.
    if set(request) != {"audio"}:
        raise InvalidAudio("untrusted diarization options")
    audio = request["audio"]
    wave = Wave(audio["Path"])
    if (audio["DurationUS"],audio["SampleRate"],audio["Channels"],audio["BitsPerSample"]) != (wave.duration_us,wave.rate,wave.channels,wave.bits):
        raise InvalidAudio("metadata mismatch")
    # At most 120M source frames (960MB mono float64), 2h at 16k is 115.2M.
    # High-rate full recordings exceeding this memory bound fail explicitly.
    signal = wave.normalized(0,wave.duration_us,max_frames=120_000_000)
    import torch
    source={"waveform":torch.from_numpy(signal).unsqueeze(0),"sample_rate":16000}
    output=None
    try:
        if pipeline.training:
            raise RuntimeError("training/cache mode forbidden")
        output=pipeline(source) # default auto, no per-window label resets
        turns=[]
        for turn,_,speaker in output.speaker_diarization.itertracks(yield_label=True):
            if not math.isfinite(turn.start) or not math.isfinite(turn.end) or turn.end<=turn.start or not isinstance(speaker,str) or not speaker.strip():
                raise InvalidOutput("speaker turn")
            start,end=round(turn.start*1e6),round(turn.end*1e6)
            start,end=max(0,start),min(wave.duration_us,end)
            if end<=start:
                raise InvalidOutput("turn outside recording support")
            turns.append({"start_us":start,"end_us":end,"RawSpeakerID":speaker,"Confidence":None})
        turns.sort(key=lambda t:(t["start_us"],t["end_us"],t["RawSpeakerID"]))
        return {"event":"result","state":"speech" if turns else "no_speech","turns":turns}
    finally:
        # Pipeline inference mode does not cache per-file embeddings. Returned
        # centroids are private, overwritten, dereferenced and never serialized.
        if output is not None and getattr(output,"speaker_embeddings",None) is not None:
            output.speaker_embeddings.fill(0)
        output=None
        source.clear()
        del source,signal
        gc.collect()
