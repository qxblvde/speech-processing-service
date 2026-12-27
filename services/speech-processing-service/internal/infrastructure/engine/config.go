package engine

import (
	"fmt"
	"strconv"
)

// ConfigFromEnv controls only infrastructure placement; job/public inputs cannot
// select devices. Zero/empty settings retain the accepted CPU defaults.
func ConfigFromEnv(getenv func(string) string, kind string) (Config, error) {
	prefix := "SPEECH_ASR_"
	if kind == "diarization" {
		prefix = "SPEECH_DIARIZATION_"
	} else if kind != "asr" {
		return Config{}, fmt.Errorf("unsupported runtime kind")
	}
	config := Config{Python: getenv("SPEECH_PYTHON"), Worker: getenv("SPEECH_WORKER"), ModelDir: getenv(prefix + "MODEL_DIR"), Device: getenv("SPEECH_DEVICE"), ComputeType: getenv(prefix + "COMPUTE_TYPE")}
	for name, target := range map[string]*int{"SPEECH_THREADS": &config.Threads, "SPEECH_CONCURRENCY": &config.Concurrency, "SPEECH_GPU_MIN_FREE_MIB": &config.MinFreeMiB} {
		if value := getenv(name); value != "" {
			n, err := strconv.Atoi(value)
			if err != nil || n <= 0 {
				return Config{}, fmt.Errorf("invalid %s", name)
			}
			*target = n
		}
	}
	return normalizeConfig(config, kind)
}
