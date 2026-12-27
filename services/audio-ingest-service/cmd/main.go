package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"audio-ingest-service/internal/application"
	"audio-ingest-service/internal/config"
	infradb "audio-ingest-service/internal/infrastructure/db"
	"audio-ingest-service/internal/infrastructure/storage"
	"audio-ingest-service/internal/infrastructure/workspace"
	"audio-ingest-service/internal/logger"
	"audio-ingest-service/internal/presentation"
	grpcserver "audio-ingest-service/internal/presentation/grpcserver"
	"audio-ingest-service/internal/presentation/handler"

	"errors"
	audiopb "github.com/DictAI/Microservices/contracts/audio"
	"github.com/DictAI/Microservices/contracts/audio/transport"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"github.com/DictAI/Microservices/contracts/speech/securetransport"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

func main() {
	if err := workspacecleanup.UploadScratchReady(); err != nil {
		slog.Error("dedicated upload scratch unavailable")
		os.Exit(1)
	}
	if err := workspacecleanup.CoordinationReady(); err != nil {
		slog.Error("shared workspace coordination unavailable")
		os.Exit(1)
	}
	log := logger.New("audio-ingest-service")
	slog.SetDefault(log)

	if os.Getenv("LOG_LEVEL") != "debug" {
		gin.SetMode(gin.ReleaseMode)
	}

	cfg := config.Load()
	if !cfg.MinIOUseSSL {
		log.Error("protected audio source requires MINIO_USE_SSL=true")
		os.Exit(1)
	}
	for _, caller := range cfg.AudioCallers {
		u, err := url.Parse(caller)
		if err != nil || u.Scheme != "spiffe" || u.Host == "" || !strings.HasPrefix(u.Path, "/service/") || u.RawQuery != "" || u.Fragment != "" {
			log.Error("invalid AUDIO_READ_CALLERS principal")
			os.Exit(1)
		}
	}
	operatorFiles := securetransport.Files{CA: cfg.TLSCA, Cert: cfg.TLSCert, Key: cfg.TLSKey, Revoked: cfg.TLSRevoked}
	tlsConfig, err := operatorFiles.Config(true, "")
	if err != nil {
		log.Error("audio TLS configuration failed", "error", err)
		os.Exit(1)
	}
	serverTLS, err := transport.Server(tlsConfig)
	if err != nil {
		log.Error("audio mTLS configuration failed", "error", err)
		os.Exit(1)
	}

	rawStorage, err := storage.NewMinIOStorage(context.Background(), storage.MinIOConfig{
		Endpoint:  cfg.MinIOEndpoint,
		AccessKey: cfg.MinIOAccessKey,
		SecretKey: cfg.MinIOSecretKey,
		Bucket:    cfg.MinIOBucket,
		UseSSL:    cfg.MinIOUseSSL,
	})
	if err != nil {
		log.Error("failed to init minio storage", "endpoint", cfg.MinIOEndpoint, "error", err)
		os.Exit(1)
	}
	log.Info("connected to minio", "endpoint", cfg.MinIOEndpoint, "bucket", cfg.MinIOBucket)

	dbConfig, err := verifiedDatabaseConfig(cfg.PostgresDSN)
	if err != nil {
		log.Error("invalid authorization database transport", "error", err)
		os.Exit(1)
	}
	db := stdlib.OpenDB(*dbConfig)
	defer db.Close()
	if err := db.PingContext(context.Background()); err != nil {
		log.Error("failed to ping postgres", "error", err)
		os.Exit(1)
	}
	log.Info("connected to postgres")

	sessionRepo := infradb.NewPostgresAnonymousSessionRepository(db)
	grantRepo := infradb.NewPostgresAudioGrantRepository(db)
	objectStorage := &storage.DelegatedStorage{Storage: rawStorage, Grants: grantRepo}

	workspaceChecker := workspace.NewHTTPAccessChecker(cfg.WorkspaceServiceURL, &http.Client{Timeout: 5 * time.Second})
	if len(os.Getenv("SERVICE_LOOKUP_SECRET")) < 32 {
		log.Error("SERVICE_LOOKUP_SECRET is required")
		os.Exit(1)
	}
	workspaceChecker.SetLookupSecret(os.Getenv("SERVICE_LOOKUP_SECRET"))
	if err := workspaceChecker.Validate(); err != nil {
		log.Error("workspace authorization transport configuration failed", "error", err)
		os.Exit(1)
	}
	grpcAudioServer := grpcserver.NewAudioIngestServiceServer(objectStorage, workspaceChecker, sessionRepo, grantRepo)
	var delegatedServer *grpcserver.DelegationServer
	var grantHandler *handler.GrantHandler

	var v2Handler *handler.V2UploadHandler
	if cfg.V2Enabled {
		if cfg.V2Version == "" || cfg.V2EngineRevision == "" || cfg.V2ConfigRevision == "" {
			log.Error("V2 upload revisions required")
			os.Exit(1)
		}
		poolConfig, parseErr := pgxpool.ParseConfig(cfg.PostgresDSN)
		if parseErr != nil {
			log.Error("V2 database configuration failed")
			os.Exit(1)
		}
		poolConfig.ConnConfig = dbConfig
		poolConfig.MaxConns = max(poolConfig.MaxConns, 16)
		pool, poolErr := pgxpool.NewWithConfig(context.Background(), poolConfig)
		if poolErr != nil {
			log.Error("V2 database startup failed")
			os.Exit(1)
		}
		defer pool.Close()
		cleanupCtx, stopCleanup := context.WithCancel(context.Background())
		defer stopCleanup()
		registry := &delegation.Registry{DB: pool}
		go workspacecleanup.Run(cleanupCtx, pool, "audio", func(ctx context.Context, w string) error { return rawStorage.CleanWorkspace(ctx, pool, w) })
		objectStorage.Processing = registry
		objectStorage.Versions = rawStorage
		objectStorage.Inventory = rawStorage
		delegatedServer = &grpcserver.DelegationServer{DB: pool, Policy: grpcAudioServer, Registry: registry, Storage: rawStorage, CertificateAllowed: func(ctx context.Context) error {
			p, ok := peer.FromContext(ctx)
			if !ok {
				return errors.New("TLS peer required")
			}
			info, ok := p.AuthInfo.(credentials.TLSInfo)
			if !ok {
				return errors.New("TLS peer required")
			}
			return operatorFiles.Check(info.State, false, "")
		}}
		grantHandler = &handler.GrantHandler{Registry: registry, Access: workspaceChecker}
		repository := &infradb.V2Uploads{DB: pool, Storage: objectStorage, Versions: rawStorage, Access: workspaceChecker, Callers: cfg.AudioCallers, Version: cfg.V2Version, EngineRevision: cfg.V2EngineRevision, ConfigRevision: cfg.V2ConfigRevision}
		v2Handler = &handler.V2UploadHandler{DB: pool, Service: &application.V2UploadService{Repository: repository, Access: workspaceChecker}}
	}

	router := presentation.NewRouter(
		cfg.JWTSecret,
		log,
		v2Handler,
		grantHandler,
	)

	netListener, err := net.Listen("tcp", ":"+cfg.GRPCPort)
	if err != nil {
		log.Error("failed to listen on grpc port", "port", cfg.GRPCPort, "error", err)
		os.Exit(1)
	}

	grpcSrv := grpcserver.NewTransportServer(serverTLS)
	if delegatedServer == nil {
		log.Error("V2 delegation must be configured before serving audio")
		os.Exit(1)
	}
	audiopb.RegisterAudioIngestServiceServer(grpcSrv, delegatedServer)
	go func() {
		log.Info("audio-ingest-service gRPC started", "port", cfg.GRPCPort)
		if err := grpcSrv.Serve(netListener); err != nil {
			log.Error("gRPC server stopped", "error", err)
			os.Exit(1)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go runCleanup(ctx, sessionRepo, objectStorage, log)

	server := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Info("audio-ingest-service started", "port", cfg.Port)
	if err := server.ListenAndServeTLS(cfg.TLSCert, cfg.TLSKey); err != nil && err != http.ErrServerClosed {
		log.Error("HTTP server stopped", "error", err)
		os.Exit(1)
	}
}

func runCleanup(ctx context.Context, repo interface {
	CleanupExpired(ctx context.Context) ([]string, error)
}, stor interface {
	Delete(ctx context.Context, key string) error
}, log *slog.Logger) {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			keys, err := repo.CleanupExpired(ctx)
			if err != nil {
				log.Error("cleanup expired sessions failed", "error", err)
				continue
			}
			for _, key := range keys {
				if err := stor.Delete(ctx, key); err != nil {
					log.Warn("failed to delete expired object", "key", key, "error", err)
				}
			}
			if len(keys) > 0 {
				log.Info("cleaned up expired anonymous sessions", "deleted_objects", len(keys))
			}
			if reconcile, ok := stor.(interface{ ReconcilePending(context.Context) error }); ok {
				if err := reconcile.ReconcilePending(ctx); err != nil {
					log.Error("reconcile tombstoned audio versions failed", "error", err)
				}
			}
			if reconcile, ok := stor.(interface{ ReconcileOrphans(context.Context) error }); ok {
				if err := reconcile.ReconcileOrphans(ctx); err != nil {
					log.Error("reconcile orphan audio versions failed", "error", err)
				}
			}
		}
	}
}
