"""Bounded-window WAV boundary, owned by the engine, not preparation.

PCM 8/16/24/32 and IEEE float 32/64; equal-channel downmix, polyphase to 16k.
No ffmpeg, file writes, hidden codec fallback, amplitude normalization or VAD.
"""
import math
import os
import struct

import numpy as np
from scipy.signal import resample_poly


class InvalidAudio(ValueError):
    pass


class Wave:
    def __init__(self, path):
        self.path = path
        with open(path, "rb") as source:
            head = source.read(12)
            if len(head) != 12 or head[:4] != b"RIFF" or head[8:] != b"WAVE":
                raise InvalidAudio("WAV header")
            end = 8 + struct.unpack_from("<I", head, 4)[0]
            if end != os.fstat(source.fileno()).st_size:
                raise InvalidAudio("truncated WAV")
            fmt = data = None
            while source.tell() < end:
                header = source.read(8)
                if len(header) != 8:
                    raise InvalidAudio("chunk header")
                kind, size = struct.unpack("<4sI", header)
                next_pos = source.tell() + size + size % 2
                if next_pos > end:
                    raise InvalidAudio("truncated chunk")
                if kind == b"fmt ":
                    if fmt is not None or size < 16:
                        raise InvalidAudio("format chunk")
                    fmt = struct.unpack("<HHIIHH", source.read(16))
                elif kind == b"data":
                    if data is not None:
                        raise InvalidAudio("duplicate data")
                    data = (source.tell(), size)
                source.seek(next_pos)
        if fmt is None or data is None:
            raise InvalidAudio("missing chunks")
        tag, self.channels, self.rate, byte_rate, self.align, self.bits = fmt
        if not (1 <= self.channels <= 8 and 8000 <= self.rate <= 192000):
            raise InvalidAudio("channel/rate limit")
        if (tag == 1 and self.bits not in (8, 16, 24, 32)) or (tag == 3 and self.bits not in (32, 64)) or tag not in (1, 3):
            raise InvalidAudio("encoding")
        if self.align != self.channels * self.bits // 8 or byte_rate != self.rate * self.align:
            raise InvalidAudio("alignment")
        self.offset, size = data
        if size == 0 or size % self.align:
            raise InvalidAudio("data size")
        self.frames = size // self.align
        self.duration_us = self.frames * 1_000_000 // self.rate
        if self.duration_us <= 0 or self.duration_us > 7_200_000_000:
            raise InvalidAudio("duration limit")
        self.tag = tag

    def normalized(self, start_us, end_us, max_frames=48_000_000):
        if not 0 <= start_us < end_us <= self.duration_us:
            raise InvalidAudio("window interval")
        # Floor aligns requested start with source frame; target times retain the
        # requested recording origin (quantization error < one source sample).
        first = start_us * self.rate // 1_000_000
        last = min(self.frames, (end_us * self.rate + 999999) // 1_000_000)
        count = last - first
        if count > max_frames:
            raise InvalidAudio("decoded window frame limit")
        mono = np.empty(count, dtype=np.float64)
        with open(self.path, "rb") as source:
            source.seek(self.offset + first * self.align)
            for pos in range(0, count, 65536):
                n = min(65536, count - pos)
                raw = source.read(n * self.align)
                if len(raw) != n * self.align:
                    raise InvalidAudio("truncated samples")
                if self.tag == 3:
                    data = np.frombuffer(raw, dtype="<f4" if self.bits == 32 else "<f8").astype(np.float64)
                elif self.bits == 8:
                    data = (np.frombuffer(raw, dtype=np.uint8).astype(np.float64) - 128) / 128
                elif self.bits == 24:
                    b = np.frombuffer(raw, dtype=np.uint8).reshape(-1, 3).astype(np.int32)
                    values = b[:, 0] | b[:, 1] << 8 | b[:, 2] << 16
                    data = ((values ^ 0x800000) - 0x800000).astype(np.float64) / 8388608
                else:
                    data = np.frombuffer(raw, dtype="<i2" if self.bits == 16 else "<i4").astype(np.float64) / 2 ** (self.bits - 1)
                if not np.isfinite(data).all() or np.any(np.abs(data) > 1):
                    raise InvalidAudio("nonfinite/out-of-range sample")
                mono[pos:pos+n] = data.reshape(n, self.channels).mean(axis=1)
        divisor = math.gcd(self.rate, 16000)
        if self.rate != 16000:
            mono = resample_poly(mono, 16000 // divisor, self.rate // divisor, window=("kaiser", 5.0), padtype="constant")
        return np.ascontiguousarray(np.clip(mono, -1, 1), dtype=np.float32)
