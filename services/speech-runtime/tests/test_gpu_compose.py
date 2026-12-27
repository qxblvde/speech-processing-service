"""Regression checks against real Compose interpolation, without starting services."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest


ROOT = Path(__file__).resolve().parents[3]
REVISION_KEYS = (
    "SPEECH_PROCESSING_VERSION",
    "SPEECH_ENGINE_REVISION",
    "SPEECH_CONFIG_REVISION",
)


@unittest.skipUnless(shutil.which("docker"), "Docker Compose CLI required; no daemon/GPU needed")
class GPUComposeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        probe = subprocess.run(["docker", "compose", "version"], capture_output=True, timeout=20)
        if probe.returncode:
            raise unittest.SkipTest("Docker Compose plugin unavailable")

    def config(self, gpu, overrides=None):
        # Keep user credentials and ambient SPEECH/COMPOSE overrides out of the
        # rendered config. The tracked env example deliberately has CPU IDs.
        env = {key: value for key, value in os.environ.items()
               if key in {"PATH", "HOME", "DOCKER_CONFIG", "SYSTEMROOT"}}
        env.update(overrides or {})
        command = ["docker", "compose", "--env-file", "infra/.env.example",
                   "-f", "infra/docker-compose.yml", "-f", "infra/docker-compose.cpu.yml"]
        if gpu:
            command.extend(["-f", "infra/docker-compose.gpu.yml"])
        command.extend(["--profile", "speech-gpu" if gpu else "speech-cpu",
                        "config", "--format", "json"])
        result = subprocess.run(command, cwd=ROOT, env=env, capture_output=True,
                                text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)["services"]

    def revisions(self, services):
        env = services["audio-ingest-service"]["environment"]
        return tuple(env[key] for key in REVISION_KEYS)

    def test_gpu_defaults_ignore_cpu_revisions_in_env_file(self):
        services = self.config(gpu=True)
        self.assertEqual(services["speech-processing-service"]["environment"]["SPEECH_DEVICE"], "cuda")
        self.assertEqual(self.revisions(services), ("gpu-v2-1", "gpu-baseline-1", "gpu-config-1"))

    def test_explicit_gpu_revisions_override_without_changing_public_keys(self):
        services = self.config(gpu=True, overrides={
            "SPEECH_GPU_PROCESSING_VERSION": "gpu-v3-test",
            "SPEECH_GPU_ENGINE_REVISION": "gpu-engine-test",
            "SPEECH_GPU_CONFIG_REVISION": "gpu-config-test",
            "SPEECH_PROCESSING_VERSION": "cpu-custom",
            "SPEECH_ENGINE_REVISION": "cpu-engine-custom",
            "SPEECH_CONFIG_REVISION": "cpu-config-custom",
        })
        self.assertEqual(self.revisions(services), ("gpu-v3-test", "gpu-engine-test", "gpu-config-test"))

    def test_cpu_overlay_keeps_cpu_revisions_when_gpu_settings_exist(self):
        services = self.config(gpu=False, overrides={
            "SPEECH_GPU_PROCESSING_VERSION": "gpu-v3-test",
            "SPEECH_GPU_ENGINE_REVISION": "gpu-engine-test",
            "SPEECH_GPU_CONFIG_REVISION": "gpu-config-test",
        })
        self.assertEqual(self.revisions(services), ("cpu-v2-1", "cpu-baseline-1", "cpu-config-1"))
        self.assertNotIn("SPEECH_DEVICE", services["speech-processing-service"]["environment"])


if __name__ == "__main__":
    unittest.main()
