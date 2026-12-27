"""ASR alignment regressions without native models or numerical dependencies.

Load the actual adapter with a private audio import seam. These tests cover
alignment/ownership/protocol output, not the WAV decoder or resampler.
"""
import importlib.util
import json
import math
from pathlib import Path
import sys
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch


class InvalidAudio(ValueError):
    pass


spec = importlib.util.spec_from_file_location(
    "asr_alignment_under_test", Path(__file__).resolve().parents[1] / "asr.py")
asr = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {"audio": NS(InvalidAudio=InvalidAudio, Wave=None)}):
    spec.loader.exec_module(asr)


def segment():
    return NS(text=" «Привет», world! ", start=0, end=2, words=[
        NS(word="Привет", start=.1, end=.5, probability=.9),
        NS(word="world", start=1.5, end=1.9, probability=.8)])


class AlignmentTests(unittest.TestCase):
    def test_bad_alignment_preserves_segment_without_invented_words(self):
        cases = {
            "zero_duration": lambda s: setattr(s.words[0], "end", .1),
            "reversed": lambda s: setattr(s.words[0], "end", .05),
            "overlapping": lambda s: setattr(s.words[1], "start", .4),
            "before_segment": lambda s: setattr(s.words[0], "start", -.1),
            "after_segment": lambda s: setattr(s.words[1], "end", 2.1),
            "unmatched_text": lambda s: setattr(s.words[1], "word", "missing"),
            "empty_word": lambda s: setattr(s.words[1], "word", " "),
            "missing_words": lambda s: setattr(s, "words", None),
            "empty_words": lambda s: setattr(s, "words", []),
        }
        for name, mutate in cases.items():
            with self.subTest(name=name):
                raw = segment()
                mutate(raw)
                value = asr.normalize_segment(raw, None, 870_000_000, 2_000_000)
                self.assertEqual(value, {
                    "start_us": 870_000_000, "end_us": 872_000_000,
                    "text": raw.text, "confidence": None, "language": None,
                    "word_timing": "unavailable", "words": [], "text_offsets": []})
                self.assertIs(asr.owned_segment(value, 870_000_000, 872_000_000), value)

    def test_valid_words_keep_exact_offsets_and_times(self):
        raw = segment()
        value = asr.normalize_segment(raw, "ru", 0, 2_000_000)
        self.assertEqual(value["word_timing"], "available")
        self.assertEqual(value["words"][0]["start_us"], 100_000)
        self.assertEqual(value["words"][1]["end_us"], 1_900_000)
        for word, offset in zip(value["words"], value["text_offsets"]):
            self.assertEqual(raw.text.encode()[offset["StartByte"]:offset["EndByte"]], word["text"].encode())
        left = asr.owned_segment(value, 0, 1_000_000)
        right = asr.owned_segment(value, 1_000_000, 2_000_000)
        self.assertEqual(left["text"] + right["text"], raw.text)

    def test_invalid_segment_or_numeric_output_still_fails(self):
        cases = [
            lambda s: setattr(s, "text", " "),
            lambda s: setattr(s, "start", -.1),
            lambda s: setattr(s, "end", 0),
            lambda s: setattr(s, "end", 2.1),
            lambda s: setattr(s, "end", math.inf),
            lambda s: setattr(s.words[0], "start", math.nan),
            lambda s: setattr(s.words[0], "end", math.inf),
            lambda s: setattr(s.words[0], "probability", math.nan),
            lambda s: setattr(s.words[0], "probability", 1.1),
            lambda s: setattr(s.words[0], "probability", -.1),
        ]
        for index, mutate in enumerate(cases):
            with self.subTest(case=index):
                raw = segment()
                # Invalid alignment must not bypass later numeric validation.
                raw.words[1].word = "missing"
                mutate(raw)
                with self.assertRaises(asr.InvalidOutput):
                    asr.normalize_segment(raw, None, 0, 2_000_000)

    def test_untimed_ownership_never_splits_or_duplicates_text(self):
        raw = segment()
        raw.words = []
        value = asr.normalize_segment(raw, None, 0, 2_000_000)
        self.assertIsNone(asr.owned_segment(value, 2_000_000, 3_000_000))
        self.assertIsNone(asr.owned_segment(value, -1_000_000, 0))
        for lower, upper in [(0, 1_000_000), (1_000_000, 2_000_000)]:
            with self.subTest(lower=lower), self.assertRaisesRegex(asr.InvalidOutput, "ownership boundary"):
                asr.owned_segment(value, lower, upper)

    def test_transcribe_preserves_good_and_unaligned_phrases_and_language(self):
        class FakeWave:
            duration_us, rate, channels, bits = 5_000_000, 48000, 1, 16
            def __init__(self, _):
                pass
            def normalized(self, start, end):
                return "decoded audio seam"

        audio = {"Path": "unused", "DurationUS": 5_000_000, "SampleRate": 48000,
                 "Channels": 1, "BitsPerSample": 16, "Windows": asr.windows(5_000_000)}
        for language, mixed in [("", False), ("ru", False), ("en", False), ("", True)]:
            with self.subTest(language=language, mixed=mixed):
                good, bad = segment(), segment()
                bad.start, bad.end = 2, 4
                bad.words = [NS(word="Привет", start=2.1, end=2.1, probability=.9)]
                model = NS(transcribe=lambda *a, **k: (iter([good, bad]), NS(language="ru")))
                with patch.object(asr, "Wave", FakeWave):
                    result = asr.transcribe(model, {"audio": audio, "language": language, "mixed": mixed})
                # Assert the real private JSON representation is serializable.
                result = json.loads(json.dumps(result, allow_nan=False))
                self.assertEqual(result["state"], "speech")
                self.assertEqual([s["text"] for s in result["segments"]], [good.text, bad.text])
                self.assertEqual([s["word_timing"] for s in result["segments"]], ["available", "unavailable"])
                self.assertEqual(result["languages"], [] if language else ["ru"])


if __name__ == "__main__":
    unittest.main()
