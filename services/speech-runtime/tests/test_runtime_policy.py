"""GPU policy checks use doubles, never substitute for a CUDA smoke run."""
from dataclasses import replace
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch, Mock
import io

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from runtime_policy import Policy, RuntimeBusy
import worker


class RuntimePolicyTests(unittest.TestCase):
    def torch(self, free=2 << 30, available=True, version="12.8"):
        return NS(cuda=NS(is_available=lambda: available, mem_get_info=lambda _: (free, 8 << 30), synchronize=lambda _: None), version=NS(cuda=version))

    def test_cpu_requires_no_cuda_import_or_lock(self):
        with patch.dict(sys.modules, {"torch": None, "ctranslate2": None}):
            Policy().check_device("asr")
            with Policy().admission():
                pass

    def test_configuration_rejects_fallback_precision_and_parallelism(self):
        for policy in (Policy(device="auto"), Policy(device="mps"), Policy(threads=0), Policy(concurrency=2), Policy(min_free_mib=0), Policy(compute_type="float16")):
            with self.subTest(policy=policy), self.assertRaises(ValueError):
                policy.validate("asr")
        with self.assertRaises(ValueError):
            Policy(device="cuda", compute_type="float16").validate("diarization")

    def test_missing_cuda_wrong_runtime_and_unsupported_precision_fail_closed(self):
        policy = Policy(device="cuda", compute_type="float16")
        ct2 = NS(get_supported_compute_types=lambda *_: {"float16"})
        for torch in (self.torch(available=False), self.torch(version="12.6")):
            with patch.dict(sys.modules, {"torch":torch,"ctranslate2":ct2}), self.assertRaises(RuntimeError):
                policy.check_device("asr")
        with patch.dict(sys.modules, {"torch":self.torch(),"ctranslate2":ct2}):
            policy.check_device("asr")
            with self.assertRaises(RuntimeError):
                replace(policy, compute_type="int8_float16").check_device("asr")

    def test_shared_device_lock_and_vram_admission(self):
        with tempfile.TemporaryDirectory() as directory:
            policy = Policy(device="cuda", compute_type="float16", lock_dir=directory)
            with patch.dict(sys.modules, {"torch":self.torch()}):
                with policy.admission():
                    with self.assertRaises(RuntimeBusy):
                        with policy.admission():
                            self.fail("second child admitted")
                with policy.admission():
                    pass
            with patch.dict(sys.modules, {"torch":self.torch(free=1)}), self.assertRaises(RuntimeBusy):
                with policy.admission():
                    self.fail("insufficient VRAM admitted")

    def test_oom_releases_admission_and_propagates_without_fallback(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(sys.modules, {"torch":self.torch()}):
            policy = Policy(device="cuda", compute_type="float16", lock_dir=directory)
            with self.assertRaisesRegex(RuntimeError, "CUDA out of memory"):
                with policy.admission():
                    raise RuntimeError("CUDA out of memory")
            with policy.admission():
                pass

    def test_cuda_versions_require_official_pinned_wheels(self):
        versions={"pyannote.audio":"4.0.7","torch":"2.11.0+cu128","torchaudio":"2.11.0+cu128","torchcodec":"0.16.0","numpy":"2.5.4","scipy":"1.18.1"}
        with patch("worker.importlib.metadata.version",side_effect=versions.__getitem__):
            worker.validate_versions("diarization", "cuda")
            for invalid in ("2.11.0+cpu", "2.11.0+cu130", "2.12.0+cu128"):
                versions["torch"] = invalid
                with self.assertRaises(RuntimeError):
                    worker.validate_versions("diarization", "cuda")

    def test_load_routes_precision_and_threads_to_existing_asr_model(self):
        policy = Policy(device="cuda", compute_type="int8_float16", threads=2)
        model = NS(encode=lambda *a, **k: None)
        constructor = Mock(return_value=model)
        # Empty checksum spec isolates routing only; real load still reads the
        # unchanged manifest and validates every file before calling this seam.
        with patch.object(Policy,"check_device"), patch("worker.validate_versions"), patch("worker.Path.read_text",return_value='{"asr":{"files":{}}}'), patch.dict(sys.modules,{"faster_whisper":NS(WhisperModel=constructor)}):
            self.assertIs(worker.load("offline", "asr", policy), model)
        constructor.assert_called_once_with("offline",device="cuda",compute_type="int8_float16",cpu_threads=2,num_workers=1,local_files_only=True)

    def test_worker_oom_exits_and_never_emits_success_or_fallback(self):
        emitted = []
        with tempfile.TemporaryDirectory() as directory:
            argv = ["worker.py","--model-dir","offline","--device","cuda","--gpu-lock-dir",directory]
            with patch("sys.argv",argv), patch("sys.stdin",io.StringIO('{"audio":{}}\n')), patch("sys.stdout",io.StringIO()), patch.dict(sys.modules,{"torch":self.torch()}), patch.object(Policy,"check_device"), patch("worker.load",return_value=object()) as load, patch("worker.transcribe",side_effect=RuntimeError("CUDA out of memory: private detail")), patch("worker.emit",side_effect=emitted.append):
                self.assertEqual(worker.main(),1)
            self.assertEqual(load.call_count,1)
            self.assertEqual(emitted, [{"event":"ready","revision":worker.REVISION},{"error":"model_failure"}])

    def test_worker_missing_gpu_never_loads_or_becomes_ready(self):
        emitted = []
        with patch("sys.argv", ["worker.py", "--model-dir", "offline", "--device", "cuda"]), patch("sys.stdout", io.StringIO()), patch.dict(sys.modules, {"torch": self.torch(available=False)}), patch("worker.load") as load, patch("worker.emit", side_effect=emitted.append):
            self.assertEqual(worker.main(), 1)
        load.assert_not_called()
        self.assertEqual(emitted, [{"error": "model_failure"}])

    def test_load_places_diarization_on_cuda_without_mixed_precision(self):
        pipeline = NS(to=Mock(), _segmentation=NS(model=NS(register_forward_pre_hook=Mock(), register_forward_hook=Mock())))
        constructor = Mock(return_value=pipeline)
        torch = self.torch()
        torch.set_num_threads, torch.set_num_interop_threads = Mock(), Mock()
        torch.device = lambda name: name
        policy = Policy(device="cuda", compute_type="float32", threads=2)
        with patch.object(Policy, "check_device"), patch("worker.validate_versions"), patch("worker.Path.read_text", return_value='{"diarization":{"files":{}}}'), patch.dict(sys.modules, {"torch": torch, "pyannote.audio": NS(Pipeline=NS(from_pretrained=constructor))}):
            self.assertIs(worker.load("offline", "diarization", policy), pipeline)
        constructor.assert_called_once_with("offline")
        pipeline.to.assert_called_once_with("cuda")
        torch.set_num_threads.assert_called_once_with(2)
        self.assertFalse(pipeline.training)
