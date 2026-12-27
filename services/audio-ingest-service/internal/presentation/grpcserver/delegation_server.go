package grpcserver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/jackc/pgx/v5/pgxpool"
	"io"
	"time"

	"audio-ingest-service/internal/application"
	pb "github.com/DictAI/Microservices/contracts/audio"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type ProcessingRegistry interface {
	Reserve(context.Context, delegation.Tuple, string, string) (delegation.Read, error)
	Check(context.Context, delegation.Read, bool) error
	Release(context.Context, delegation.Read) error
}

// DelegationServer is the only production GetAudio registration. The inner
// server retains owner/workspace/session policy, but cannot bypass this boundary.
type DelegationServer struct {
	DB *pgxpool.Pool
	pb.UnimplementedAudioIngestServiceServer
	Policy             *AudioIngestServiceServer
	Registry           ProcessingRegistry
	Storage            application.VersionedStorage
	CertificateAllowed func(context.Context) error
}
type pinnedStorage struct {
	application.Storage
	versions     application.VersionedStorage
	key, version string
}

func (s pinnedStorage) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if key != s.key {
		return nil, delegation.ErrDenied
	}
	return s.versions.GetVersion(ctx, s.key, s.version)
}

type deadlineStream struct {
	pb.AudioIngestService_GetAudioServer
	ctx context.Context
}

func (s deadlineStream) Context() context.Context { return s.ctx }

func (s *DelegationServer) GetAudio(req *pb.GetAudioRequest, stream pb.AudioIngestService_GetAudioServer) error {
	if s.Policy == nil || s.Registry == nil || s.Storage == nil || s.CertificateAllowed == nil {
		return status.Error(codes.Unavailable, "delegation unavailable")
	}
	if req == nil {
		return status.Error(codes.InvalidArgument, "request required")
	}
	md, ok := metadata.FromIncomingContext(stream.Context())
	if !ok {
		return status.Error(codes.PermissionDenied, "delegation required")
	}
	readOne := func(name string) string {
		v := md.Get(name)
		if len(v) != 1 {
			return ""
		}
		return v[0]
	}
	t := delegation.Tuple{GrantID: readOne("dictai-grant-id"), JobID: readOne("dictai-job-id"), Version: readOne("dictai-processing-version"), AudioID: req.GetAudioId(), OwnerID: req.GetUploaderUserId(), WorkspaceID: req.GetWorkspaceId()}
	if s.DB != nil {
		scope, e := workspacecleanup.Scope(stream.Context(), s.DB, t.WorkspaceID, t.OwnerID)
		if e != nil {
			return status.Error(codes.Unavailable, "account authority unavailable")
		}
		release, e := workspacecleanup.Gate(stream.Context(), s.DB, scope)
		if e != nil {
			return status.Error(codes.PermissionDenied, "workspace unavailable")
		}
		defer release()
	}
	if readOne("dictai-delegation-version") != "1" || len(t.GrantID) != 43 || t.JobID == "" || t.Version == "" {
		return status.Error(codes.PermissionDenied, "delegation required")
	}
	caller, err := callerIdentity(stream.Context())
	if err != nil {
		return err
	}
	if err = s.CertificateAllowed(stream.Context()); err != nil {
		return status.Error(codes.Unauthenticated, "certificate denied")
	}
	p, _ := peer.FromContext(stream.Context())
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.PeerCertificates) == 0 {
		return status.Error(codes.Unauthenticated, "certificate required")
	}
	fingerprint := sha256.Sum256(tlsInfo.State.PeerCertificates[0].Raw)
	auth, cancel := context.WithTimeout(stream.Context(), 500*time.Millisecond)
	read, err := s.Registry.Reserve(auth, t, caller, hex.EncodeToString(fingerprint[:]))
	cancel()
	if errors.Is(err, delegation.ErrRenewable) {
		st, _ := status.New(codes.PermissionDenied, "owner reauthorization required").WithDetails(&errdetails.ErrorInfo{Reason: "PROCESSING_GRANT_REAUTHORIZATION", Domain: "dictai"})
		return st.Err()
	}
	if errors.Is(err, delegation.ErrDenied) {
		return status.Error(codes.PermissionDenied, "delegation denied")
	}
	if err != nil {
		return status.Error(codes.Unavailable, "delegation unavailable")
	}
	defer func() {
		ctx, stop := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer stop()
		_ = s.Registry.Release(ctx, read)
	}()
	ctx, stop := context.WithDeadline(stream.Context(), read.Expires)
	defer stop()
	policy := *s.Policy
	policy.storage = pinnedStorage{versions: s.Storage, key: read.Source.Key, version: read.Source.Version}
	lastRenew := time.Now()
	policy.processingCheck = func(ctx context.Context) error {
		if err := s.CertificateAllowed(ctx); err != nil {
			return status.Error(codes.Unauthenticated, "certificate denied")
		}
		renew := time.Since(lastRenew) >= 10*time.Second
		if err := s.Registry.Check(ctx, read, renew); err != nil {
			return status.Error(codes.PermissionDenied, "delegation ended")
		}
		if renew {
			lastRenew = time.Now()
		}
		return nil
	}
	return policy.GetAudio(req, deadlineStream{stream, ctx})
}
