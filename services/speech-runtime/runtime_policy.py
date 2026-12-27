"""Offline runtime placement. GPU admission is local to one container/device.

No fallback: an unavailable/unsupported requested device always fails readiness.
The shared flock serializes ASR and diarization native calls across children.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path


class RuntimeBusy(RuntimeError):
    pass


@dataclass(frozen=True)
class Policy:
    device: str = "cpu"
    compute_type: str = "int8"
    threads: int = 4
    concurrency: int = 1
    min_free_mib: int = 1024
    lock_dir: str = "/tmp"

    def validate(self, kind):
        if kind not in {"asr", "diarization"} or self.device not in {"cpu", "cuda"}:
            raise ValueError("unsupported device/kind")
        if self.concurrency != 1 or not 1 <= self.threads <= 16 or self.min_free_mib < 1:
            raise ValueError("invalid runtime limits")
        allowed = {"int8"} if self.device == "cpu" else {"float16", "int8_float16", "float32"}
        if kind == "diarization":
            allowed = {"float32"}  # mixed-precision diarization needs a separate quality baseline
        if self.compute_type not in allowed:
            raise ValueError("unsupported precision")
        return self

    def check_device(self, kind):
        self.validate(kind)
        if self.device == "cpu":
            return
        import torch
        if not torch.cuda.is_available() or torch.version.cuda != "12.8":
            raise RuntimeError("CUDA 12.8 device required")
        if kind == "asr":
            import ctranslate2
            if self.compute_type not in ctranslate2.get_supported_compute_types("cuda", 0):
                raise RuntimeError("unsupported CUDA compute type")

    @contextmanager
    def admission(self):
        if self.device == "cpu":
            yield
            return
        import fcntl
        import torch
        # Both supervised children receive the same container-private directory.
        directory = Path(self.lock_dir)
        with (directory / "dictai-gpu-0.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeBusy("GPU occupied") from exc
            try:
                free, _ = torch.cuda.mem_get_info(0)
                if free < self.min_free_mib * 1024 * 1024:
                    raise RuntimeBusy("insufficient free VRAM")
                yield
                torch.cuda.synchronize(0)
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
