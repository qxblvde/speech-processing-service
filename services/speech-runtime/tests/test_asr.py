import math
from pathlib import Path
import struct
import sys
import tempfile
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import numpy as np
from asr import InvalidOutput, UnsupportedLanguage, normalize_segment, owned_segment, transcribe, windows
from audio import InvalidAudio, Wave
import worker


def wav(path, tag=1, bits=16, channels=1, rate=16000, samples=None):
    values = np.asarray(samples if samples is not None else .5*np.sin(np.arange(400)*2*np.pi*440/rate))
    values = np.repeat(values[:, None], channels, axis=1)
    if tag == 3:
        data = values.astype("<f4" if bits == 32 else "<f8").tobytes()
    elif bits == 8:
        data = np.round(values * 128 + 128).astype(np.uint8).tobytes()
    elif bits == 24:
        integers = np.round(values * 8388608).astype(np.int32).ravel()
        data = np.stack([integers & 255, integers >> 8 & 255, integers >> 16 & 255], axis=1).astype(np.uint8).tobytes()
    else:
        data = np.round(values * 2**(bits-1)).astype("<i2" if bits == 16 else "<i4").tobytes()
    align = channels * bits // 8
    body = b"fmt " + struct.pack("<IHHIIHH", 16, tag, channels, rate, rate*align, align, bits) + b"data" + struct.pack("<I", len(data)) + data
    if len(data) % 2:
        body += b"\0"
    Path(path).write_bytes(b"RIFF" + struct.pack("<I", len(body)+4) + b"WAVE" + body)


def segment(text=" Привет, world!", start=0, end=2):
    return NS(text=text, start=start, end=end,
              words=[NS(word=" Привет,", start=start, end=start+.5, probability=.9),
                     NS(word=" world!", start=end-.5, end=end, probability=.8)])


class AudioTests(unittest.TestCase):
    def test_encoding_channel_rate_matrix(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"source"
            for tag, bits in [(1, 8), (1, 16), (1, 24), (1, 32), (3, 32), (3, 64)]:
                for channels in (1, 2):
                    for rate in (8000, 16000, 44100, 48000):
                        with self.subTest(tag=tag, bits=bits, channels=channels, rate=rate):
                            wav(path, tag, bits, channels, rate)
                            source = Wave(path)
                            output = source.normalized(0, source.duration_us)
                            self.assertEqual(output.dtype, np.float32)
                            self.assertLessEqual(abs(len(output)/16000 - 400/rate), 1/16000)
                            self.assertTrue(np.isfinite(output).all())
                            self.assertGreater(np.max(output), .3)

    def test_antiphase_and_invalid_samples(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"source"
            wav(path, 3, 32, 2, samples=[.5]*8)
            raw = bytearray(path.read_bytes())
            for pos in range(48, len(raw), 8):
                struct.pack_into("<f", raw, pos, -.5)
            path.write_bytes(raw)
            np.testing.assert_array_equal(Wave(path).normalized(0, 500), np.zeros(8))
            for invalid in (float("nan"), float("inf"), 1.1):
                wav(path, 3, 64, samples=[invalid]*8)
                with self.assertRaises(InvalidAudio):
                    Wave(path).normalized(0, 500)

    def test_corrupt_truncated_and_limits(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"source"
            for data in (b"", b"RIFF", b"not wave"):
                path.write_bytes(data)
                with self.assertRaises(InvalidAudio):
                    Wave(path)
            wav(path)
            path.write_bytes(path.read_bytes()[:-1])
            with self.assertRaises(InvalidAudio):
                Wave(path)
            wav(path, channels=9)
            with self.assertRaises(InvalidAudio):
                Wave(path)


class ASRTests(unittest.TestCase):
    def test_requested_language_is_not_detected_and_silence_has_no_language(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"source"
            wav(path, samples=[0]*32000)
            audio = {"Path":str(path), "DurationUS":2_000_000,"SampleRate":16000,"Channels":1,"BitsPerSample":16,"Windows":windows(2_000_000)}
            for language, mixed in (("ru",False),("en",False),(None,False),(None,True)):
                for speech in (False,True):
                    with self.subTest(language=language,mixed=mixed,speech=speech):
                        model = NS(transcribe=lambda *a, **k: (iter([segment()] if speech else []), NS(language=language or "en")))
                        result = transcribe(model,{"audio":audio,"language":language,"mixed":mixed})
                        self.assertEqual(result["languages"], ["en"] if language is None and speech else [])
                        for item in result["segments"]:
                            self.assertEqual(item["language"],language)
                            for word in item["words"]:
                                self.assertEqual(word["language"],language)

    def test_model_and_runtime_mismatch_prevent_readiness(self):
        with patch("worker.importlib.metadata.version", return_value="0"):
            with self.assertRaisesRegex(RuntimeError, "version mismatch"):
                worker.load("unused")
        versions = {"faster-whisper":"1.2.1", "ctranslate2":"4.8.3", "numpy":"2.5.4", "scipy":"1.18.1", "av":"18.1.0"}
        with tempfile.TemporaryDirectory() as tmp, patch("worker.importlib.metadata.version", side_effect=versions.__getitem__):
            (Path(tmp)/"config.json").write_bytes(b"wrong model")
            with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
                worker.load(tmp)

    def test_text_offsets_and_ownership(self):
        value = normalize_segment(segment(), None, 870_000_000, 2_000_000)
        encoded = value["text"].encode()
        for word, offset in zip(value["words"], value["text_offsets"]):
            self.assertEqual(encoded[offset["StartByte"]:offset["EndByte"]].decode(), word["text"])
            self.assertIsNone(word["language"])
        left = owned_segment(value, 0, 871_000_000)
        right = owned_segment(value, 871_000_000, 900_000_000)
        self.assertEqual(left["text"] + right["text"], value["text"])
        self.assertEqual(right["text_offsets"][0]["StartByte"], 0)
        self.assertIsNone(value["confidence"])

    def test_invalid_output_is_not_silently_repaired(self):
        for mutate in (lambda s: setattr(s.words[0], "probability", float("nan")),
                       lambda s: setattr(s.words[0], "start", math.inf),
                       lambda s: setattr(s, "end", math.inf)):
            source = segment()
            mutate(source)
            with self.assertRaises(InvalidOutput):
                normalize_segment(source, "ru", 0, 2_000_000)

    def test_two_hour_windows_lazy_decode_and_ownership(self):
        duration = 7_200_000_000
        manifest = windows(duration)
        self.assertEqual(len(manifest), 9)
        calls = []
        class FakeWave:
            duration_us, rate, channels, bits = duration, 16000, 1, 16
            def __init__(self, _):
                pass
            def normalized(self, start, end):
                calls.append((start, end))
                return start
        class FakeModel:
            def transcribe(self, origin, **kwargs):
                self.options = kwargs
                # Same two words straddle each ownership boundary in both windows.
                raw = []
                for boundary in range(885_000_000, duration, 870_000_000):
                    local = (boundary-origin)/1e6
                    if 1 <= local <= 899:
                        raw.append(segment(start=local-1, end=local+1))
                return iter(raw), NS(language="en")
        model = FakeModel()
        with patch("asr.Wave", FakeWave):
            output = transcribe(model, {"audio": {"Path":"fake", "DurationUS":duration, "SampleRate":16000,"Channels":1,"BitsPerSample":16,"Windows":manifest}, "mixed":True})
        words = [w for s in output["segments"] for w in s["words"]]
        self.assertEqual(len(words), 16)
        self.assertEqual(len({(w["start_us"],w["text"]) for w in words}), 16)
        self.assertEqual(calls, [(w["StartUS"],w["EndUS"]) for w in manifest])
        self.assertTrue(model.options["multilingual"])

    def test_silence_metadata_and_language(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"source"
            wav(path, samples=[0]*16000)
            audio = {"Path":str(path), "DurationUS":1_000_000,"SampleRate":16000,"Channels":1,"BitsPerSample":16,"Windows":windows(1_000_000)}
            model = NS(transcribe=lambda *a, **k: (iter([]), NS(language="en")))
            self.assertEqual(transcribe(model, {"audio":audio})["state"], "no_speech")
            with self.assertRaises(UnsupportedLanguage):
                transcribe(model, {"audio":audio,"language":"xx"})
            audio["Windows"] = []
            with self.assertRaises(InvalidAudio):
                transcribe(model, {"audio":audio})


if __name__ == "__main__":
    unittest.main()
