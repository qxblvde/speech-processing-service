package config

import (
	"log"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Port                string
	GRPCPort            string
	TLSCA               string
	TLSCert             string
	TLSKey              string
	TLSRevoked          string
	AudioCallers        []string
	JWTSecret           string
	WorkspaceServiceURL string
	PostgresDSN         string
	V2Enabled           bool
	V2Version           string
	V2EngineRevision    string
	V2ConfigRevision    string

	MinIOEndpoint  string
	MinIOAccessKey string
	MinIOSecretKey string
	MinIOBucket    string
	MinIOUseSSL    bool
}

func Load() *Config {
	if value := os.Getenv("AUDIO_INGEST_V2_ENABLED"); value != "" && value != "false" && value != "true" {
		log.Fatal("AUDIO_INGEST_V2_ENABLED must be true or false")
	}
	return &Config{
		Port:                requiredEnv("AUDIO_INGEST_SERVICE_PORT"),
		GRPCPort:            requiredEnv("AUDIO_INGEST_SERVICE_GRPC_PORT"),
		TLSCA:               requiredEnv("AUDIO_TLS_CA"),
		TLSCert:             requiredEnv("AUDIO_TLS_CERT"),
		TLSKey:              requiredEnv("AUDIO_TLS_KEY"),
		TLSRevoked:          requiredEnv("AUDIO_TLS_REVOKED"),
		AudioCallers:        strings.Split(requiredEnv("AUDIO_READ_CALLERS"), ","),
		JWTSecret:           requiredEnv("AUTH_SERVICE_JWT_SECRET"),
		WorkspaceServiceURL: requiredEnv("AUDIO_INGEST_WORKSPACE_SERVICE_URL"),
		PostgresDSN:         requiredEnv("AUDIO_INGEST_POSTGRES_DSN"),
		V2Enabled:           os.Getenv("AUDIO_INGEST_V2_ENABLED") == "true",
		V2Version:           os.Getenv("SPEECH_PROCESSING_VERSION"),
		V2EngineRevision:    os.Getenv("SPEECH_ENGINE_REVISION"),
		V2ConfigRevision:    os.Getenv("SPEECH_CONFIG_REVISION"),

		MinIOEndpoint:  requiredEnv("AUDIO_INGEST_MINIO_ENDPOINT"),
		MinIOAccessKey: requiredEnv("MINIO_ACCESS_KEY"),
		MinIOSecretKey: requiredEnv("MINIO_SECRET_KEY"),
		MinIOBucket:    requiredEnv("AUDIO_INGEST_MINIO_BUCKET"),
		MinIOUseSSL:    requiredBoolEnv("MINIO_USE_SSL"),
	}
}

func requiredEnv(key string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		log.Fatalf("%s not set", key)
	}

	return value
}

func requiredBoolEnv(key string) bool {
	raw := requiredEnv(key)

	parsed, err := strconv.ParseBool(raw)
	if err != nil {
		log.Fatalf("%s must be bool, got %q", key, raw)
	}

	return parsed
}
