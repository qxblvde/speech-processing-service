"""Structural JSON contract tests, complementing Go cross-field validation."""

import copy
import json
from pathlib import Path
import unittest

from jsonschema import Draft202012Validator


ROOT = Path(__file__).resolve().parent


class TranscriptSchemaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        schema = json.loads((ROOT / "transcript.schema.json").read_text())
        Draft202012Validator.check_schema(schema)
        cls.validator = Draft202012Validator(schema)
        cls.fixture = json.loads((ROOT / "examples/anonymous.json").read_text())

    def test_examples(self):
        for path in sorted((ROOT / "examples").glob("*.json")):
            with self.subTest(example=path.name):
                self.validator.validate(json.loads(path.read_text()))

    def test_missing_fields_rejected_even_when_go_zero_value_is_valid(self):
        for name in ["start_us", "confidence", "words"]:
            data = copy.deepcopy(self.fixture)
            del data["segments"][0][name]
            with self.subTest(field=name):
                self.assertFalse(self.validator.is_valid(data))

    def test_identity_payloads_are_not_part_of_any_shape(self):
        for path in [(), ("access",), ("engines", 0), ("speakers", 0),
                     ("segments", 0), ("segments", 0, "words", 0)]:
            data = copy.deepcopy(self.fixture)
            target = data
            for key in path:
                target = target[key]
            target["embedding"] = [0.1, 0.2]
            with self.subTest(path=path):
                self.assertFalse(self.validator.is_valid(data))

    def test_states_and_timing_cannot_hide_or_invent_words(self):
        mutations = [
            lambda d: d.update(speech_state="no_speech"),
            lambda d: d.update(segments=[]),
            lambda d: d["segments"][0].update(word_timing="unavailable"),
            lambda d: d["segments"][0].update(words=[]),
            lambda d: d["segments"][0].update(words=None),
            lambda d: d["segments"][0].update(start_us=0.5),
            lambda d: d["segments"][0].update(confidence=1.1),
            lambda d: d.update(duration_us=2**53),
        ]
        for i, mutate in enumerate(mutations):
            data = copy.deepcopy(self.fixture)
            mutate(data)
            with self.subTest(case=i):
                self.assertFalse(self.validator.is_valid(data))

    def test_engine_roles_and_explicit_absence(self):
        data = copy.deepcopy(self.fixture)
        self.assertTrue(self.validator.is_valid(data))
        data["segments"][0]["confidence"] = 0
        self.assertTrue(self.validator.is_valid(data))
        data["engines"][0]["role"] = "asr"
        self.assertFalse(self.validator.is_valid(data))
        diarization = copy.deepcopy(data["engines"][0])
        diarization["role"] = "diarization"
        data["engines"].append(diarization)
        self.assertTrue(self.validator.is_valid(data))
        data["engines"][1]["role"] = "asr"
        self.assertFalse(self.validator.is_valid(data))

    def test_explicit_unicode_whitespace_policy(self):
        # White_Space (not the broader Python regex \\s category) matches Go TrimSpace.
        for text in ["\u001c", "\u001d", "\u001e", "\u001f", "\u200b"]:
            data = copy.deepcopy(self.fixture)
            data["recording_id"] = text + "id"
            data["segments"][0]["text"] = text
            self.assertTrue(self.validator.is_valid(data), repr(text))
        for text in ["\u0085", "\u00a0", "\u1680", "\u2001", "\u202f", "\u205f", "\u3000"]:
            data = copy.deepcopy(self.fixture)
            data["segments"][0]["text"] = text
            self.assertFalse(self.validator.is_valid(data), repr(text))
            data["segments"][0]["text"] = "speech"
            data["recording_id"] = text + "id"
            self.assertFalse(self.validator.is_valid(data), repr(text))

    def test_trailing_lf_not_allowed_in_identifiers_or_language(self):
        for path in [("recording_id",), ("language",), ("speakers", 0, "speaker_id"),
                     ("speakers", 0, "label"), ("segments", 0, "speaker_id")]:
            data = copy.deepcopy(self.fixture)
            target = data
            for key in path[:-1]:
                target = target[key]
            target[path[-1]] += "\n"
            with self.subTest(path=path):
                self.assertFalse(self.validator.is_valid(data))


if __name__ == "__main__":
    unittest.main()
