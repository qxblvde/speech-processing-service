package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"github.com/DictAI/Microservices/contracts/speech/securetransport"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/audio"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/engine"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/messaging"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/observability"
	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		client := http.Client{Timeout: 2 * time.Second}
		resp, err := client.Get("http://127.0.0.1:8090/readyz")
		if err != nil {
			os.Exit(1)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			os.Exit(1)
		}
		return
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "speech-processing-service"))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil && ctx.Err() == nil {
		slog.Error("speech service stopped", "reason", "startup_or_dependency_failure")
		os.Exit(1)
	}
}
func required(name string) (string, error) {
	v := os.Getenv(name)
	if v == "" {
		return "", errors.New("missing " + name)
	}
	return v, nil
}
func run(ctx context.Context) error {
	if err := workspacecleanup.CoordinationReady(); err != nil {
		return err
	}
	asrConfig, err := engine.ConfigFromEnv(os.Getenv, "asr")
	if err != nil {
		return err
	}
	diarConfig, err := engine.ConfigFromEnv(os.Getenv, "diarization")
	if err != nil {
		return err
	}
	cfg := map[string]string{}
	for _, name := range []string{"SPEECH_POSTGRES_DSN", "NATS_URL", "SPEECH_ARTIFACT_DIR", "AUDIO_SOURCE_ENDPOINT", "AUDIO_TLS_SERVER_NAME", "AUDIO_TLS_CA", "AUDIO_TLS_CERT", "AUDIO_TLS_KEY", "SPEECH_ASR_MODEL_DIR", "SPEECH_DIARIZATION_MODEL_DIR", "SPEECH_PYTHON", "SPEECH_WORKER"} {
		v, err := required(name)
		if err != nil {
			return err
		}
		cfg[name] = v
	}
	db, err := pgxpool.New(ctx, cfg["SPEECH_POSTGRES_DSN"])
	if err != nil {
		return err
	}
	defer db.Close()
	if err = db.Ping(ctx); err != nil {
		return err
	}
	files, err := p.NewFileArtifacts(cfg["SPEECH_ARTIFACT_DIR"])
	if err != nil {
		return err
	}
	defer files.Close()
	files.DB = db
	source, err := audio.NewGRPCSource(audio.SourceConfig{Endpoint: cfg["AUDIO_SOURCE_ENDPOINT"], ServerName: cfg["AUDIO_TLS_SERVER_NAME"], CAFile: cfg["AUDIO_TLS_CA"], CertFile: cfg["AUDIO_TLS_CERT"], KeyFile: cfg["AUDIO_TLS_KEY"]})
	if err != nil {
		return err
	}
	defer source.Close()
	normalizer, err := audio.NewNormalizer(audio.Config{TempDir: os.Getenv("TMPDIR"), MaxBytes: 1 << 30, MaxDurationUS: 7200000000, WindowUS: 900000000, OverlapUS: 30000000, MaxWindows: 10000})
	if err != nil {
		return err
	}
	asr, err := engine.NewASR(asrConfig)
	if err != nil {
		return err
	}
	defer asr.Close()
	diar, err := engine.NewDiarizer(diarConfig)
	if err != nil {
		return err
	}
	defer diar.Close()
	nc, err := securetransport.Connect(cfg["NATS_URL"])
	if err != nil {
		return err
	}
	defer nc.Close()
	broker, err := messaging.NewBroker(nc, 1, time.Minute)
	if err != nil {
		return err
	}
	ready := func() bool { return asr.Ready() && diar.Ready() && nc.IsConnected() }
	go workspacecleanup.Run(ctx, db, "files", func(ctx context.Context, w string) error {
		if e := workspacecleanup.CleanupTemp(os.Getenv("TMPDIR"), w, "dictai-audio-"); e != nil {
			return e
		}
		return files.CleanWorkspace(ctx, db, w)
	})
	go workspacecleanup.Run(ctx, db, "broker", func(ctx context.Context, w string) error { return workspacecleanup.CleanBroker(ctx, db, broker.JS, w) })
	metrics := (&observability.HTTP{DB: db, Ready: ready, BrokerStats: func(ctx context.Context) (uint64, int, error) {
		info, e := broker.JS.ConsumerInfo(messaging.JobsStream, messaging.Consumer, nats.Context(ctx))
		if e != nil {
			return 0, 0, e
		}
		return info.NumPending, info.NumAckPending, nil
	}, Models: map[string]func() bool{"asr": asr.Ready, "diarization": diar.Ready}, PeakRSS: map[string]func() int64{"asr": asr.PeakRSSBytes, "diarization": diar.PeakRSSBytes}}).Handler()
	server := &http.Server{Addr: ":8090", Handler: metrics, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	serverErr := make(chan error, 1)
	go func() { serverErr <- server.ListenAndServe() }()
	defer func() {
		stop, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = server.Shutdown(stop)
	}()
	modelsDone := make(chan struct{})
	go func() {
		defer close(modelsDone)
		for run.Err() == nil {
			loading, stop := context.WithTimeout(run, 10*time.Minute)
			if !asr.Ready() {
				if e := asr.Start(loading); e != nil {
					slog.Warn("model unavailable", "kind", "asr", "revision", engine.ASRRevision)
				}
			}
			if !diar.Ready() {
				if e := diar.Start(loading); e != nil {
					slog.Warn("model unavailable", "kind", "diarization", "revision", engine.DiarizationRevision)
				}
			}
			stop()
			select {
			case <-run.Done():
				return
			case <-time.After(5 * time.Second):
			}
		}
	}()
	defer func() { cancel(); <-modelsDone }()
	repo := &p.Repository{DB: db}
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "speech-worker"
	}
	registry := &delegation.Registry{DB: db}
	worker := &messaging.Worker{Broker: broker, Grants: registry, Delivery: &messaging.Delivery{Repository: repo, Publisher: broker}, Config: messaging.WorkerConfig{ID: hostname, Workers: 1, LeaseTTL: 30 * time.Second, Heartbeat: 5 * time.Second, RetryDelay: 5 * time.Second, Ready: ready}, Factory: func(l p.Lease) (messaging.Processor, error) {
		return &messaging.CheckpointPipeline{Repository: repo, Files: files, Lease: l, Backoff: 5 * time.Second, Base: app.ProcessAudio{Preparation: audio.Preparation{Source: audio.BoundSource{Source: source, Registry: registry, Job: l.Job}, Normalizer: normalizer}, ASR: asr, Diarization: diar, Timeout: 6 * time.Hour}}, nil
	}}
	workErr := make(chan error, 1)
	go func() { workErr <- worker.Run(run) }()
	select {
	case err = <-serverErr:
		cancel()
		<-workErr
		return err
	case err = <-workErr:
		return err
	case <-ctx.Done():
		cancel()
		<-workErr
		return ctx.Err()
	}
}
