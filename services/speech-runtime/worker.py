"""Private supervised pipe worker. No public transport, downloads or job lifecycle."""
import argparse
import hashlib
import importlib.metadata
import json
import resource
from pathlib import Path
import sys

from asr import REVISION, InvalidOutput, UnsupportedLanguage, transcribe
from audio import InvalidAudio
from runtime_policy import Policy, RuntimeBusy


def emit(value):
    if value.get("event") in ("ready", "result"):
        value["peak_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    sys.__stdout__.write(json.dumps(value, ensure_ascii=False, allow_nan=False) + "\n")
    sys.__stdout__.flush()


def validate_versions(kind="asr", device="cpu"):
    versions={"faster-whisper": "1.2.1", "ctranslate2": "4.8.3", "numpy": "2.5.4", "scipy": "1.18.1", "av": "18.1.0"}
    if kind=="diarization":
        versions={"pyannote.audio":"4.0.7","torch":"2.11.0","torchaudio":"2.11.0","torchcodec":"0.16.0","numpy":"2.5.4","scipy":"1.18.1"}
    elif device == "cuda":
        versions["torch"] = "2.11.0"
    for package, expected in versions.items():
        actual = importlib.metadata.version(package)
        allowed = ({expected, expected + "+cpu"} if device == "cpu" else {expected + "+cu128"}) if package in {"torch", "torchaudio"} else {expected}
        if actual not in allowed:
            raise RuntimeError("runtime version mismatch")

def load(directory,kind="asr",policy=None):
    policy = policy or Policy(compute_type="float32" if kind == "diarization" else "int8")
    policy.check_device(kind)
    validate_versions(kind, policy.device)
    spec = json.loads(Path(__file__).with_name("models.json").read_text())[kind]
    for name, expected in spec["files"].items():
        with (Path(directory) / name).open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        if digest != expected:
            raise RuntimeError("model checksum mismatch")
    if kind=="diarization":
        import torch
        from pyannote.audio import Pipeline
        torch.set_num_threads(policy.threads)
        torch.set_num_interop_threads(1)
        pipeline=Pipeline.from_pretrained(directory)
        pipeline.to(torch.device(policy.device))
        pipeline.training=False
        pipeline._segmentation.model.register_forward_pre_hook(lambda *_:emit({"event":"inference_enter"}))
        pipeline._segmentation.model.register_forward_hook(lambda *_:emit({"event":"inference_exit"}))
        return pipeline
    from faster_whisper import WhisperModel
    model = WhisperModel(directory, device=policy.device, compute_type=policy.compute_type, cpu_threads=policy.threads, num_workers=policy.concurrency, local_files_only=True)
    original = model.encode

    def encode(*args, **kwargs):
        emit({"event": "inference_enter"})
        try:
            return original(*args, **kwargs)
        finally:
            emit({"event": "inference_exit"})

    model.encode = encode
    return model


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-dir", required=True)
    parser.add_argument("--kind",choices=("asr","diarization"),default="asr")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--compute-type")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--min-free-mib", type=int, default=1024)
    parser.add_argument("--gpu-lock-dir", default="/tmp")
    args = parser.parse_args()
    # Provider output never shares the protocol stream or becomes application logs.
    sys.stdout = sys.stderr
    try:
        precision = args.compute_type or ("float32" if args.kind == "diarization" else "float16" if args.device == "cuda" else "int8")
        policy = Policy(args.device, precision, args.threads, args.concurrency, args.min_free_mib, args.gpu_lock_dir)
        policy.check_device(args.kind)
        with policy.admission():
            model = load(args.model_dir,args.kind,policy)
    except Exception:
        emit({"error": "model_failure"})
        return 1
    from diarization import REVISION as DIARIZATION_REVISION,diarize
    emit({"event": "ready", "revision": REVISION if args.kind=="asr" else DIARIZATION_REVISION})
    for line in sys.stdin:
        try:
            if len(line) > 65536:
                raise InvalidAudio("request size")
            with policy.admission():
                result = (transcribe if args.kind=="asr" else diarize)(model, json.loads(line))
            emit(result)
        except RuntimeBusy:
            emit({"error": "runtime_busy"})
        except InvalidAudio:
            emit({"error": "invalid_audio"})
        except UnsupportedLanguage:
            emit({"error": "unsupported_language"})
        except InvalidOutput:
            emit({"error": "invalid_model_output"})
            return 1
        except Exception:
            emit({"error": "model_failure"})
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
