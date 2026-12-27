import sys
from pathlib import Path
import unittest
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import worker

class CPUVersions(unittest.TestCase):
    def test_official_cpu_wheels_and_reject_cuda_or_version_drift(self):
        versions = {"pyannote.audio":"4.0.7", "torch":"2.11.0+cpu", "torchaudio":"2.11.0+cpu", "torchcodec":"0.16.0", "numpy":"2.5.4", "scipy":"1.18.1"}
        with patch("worker.importlib.metadata.version", side_effect=versions.__getitem__):
            worker.validate_versions("diarization")
            for bad in ("2.11.0+cu128", "2.12.0"):
                versions["torch"] = bad
                with self.assertRaises(RuntimeError):
                    worker.validate_versions("diarization")
